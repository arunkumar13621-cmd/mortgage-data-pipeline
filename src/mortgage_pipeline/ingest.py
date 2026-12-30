"""Step 1 and 3: verify the incoming file, then land it unchanged in the bronze layer."""
from __future__ import annotations

import urllib.request
import zipfile
from pathlib import Path

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.csv as pacsv

from .common import RunContext, delta_exists, read_delta, sha256_file, utc_now, write_delta


class SourceIntegrityError(RuntimeError):
    """The file does not match its expected checksum or row count."""


def verify_source(ctx: RunContext) -> dict:
    src = ctx.cfg["source"]
    zip_path = ctx.root / src["zip_path"]
    if not zip_path.exists():
        zip_path.parent.mkdir(parents=True, exist_ok=True)
        ctx.log("source_download_started", url=src["mirror_url"])
        urllib.request.urlretrieve(src["mirror_url"], zip_path)  # retried by the orchestrator
    csv_path = zip_path.parent / src["csv_name"]
    with zipfile.ZipFile(zip_path) as zf:
        if src["csv_name"] not in zf.namelist():
            raise SourceIntegrityError(f"{src['csv_name']} not found inside {zip_path.name}")
        if not csv_path.exists() or csv_path.stat().st_size != zf.getinfo(src["csv_name"]).file_size:
            zf.extract(src["csv_name"], zip_path.parent)
    csv_sha = sha256_file(csv_path)
    if csv_sha != src["expected_csv_sha256"]:
        raise SourceIntegrityError(f"checksum mismatch: got {csv_sha}, expected {src['expected_csv_sha256']}")
    rel = lambda path: str(path.relative_to(ctx.root)) if path.is_relative_to(ctx.root) else str(path)
    info = {"zip_path": rel(zip_path), "zip_sha256": sha256_file(zip_path), "csv_path": rel(csv_path),
            "csv_sha256": csv_sha, "csv_bytes": csv_path.stat().st_size, "checksum_verified": True}
    ctx.state["source"] = info
    ctx.log("source_verified", **info)
    return info


def already_ingested(ctx: RunContext, sha: str) -> bool:
    log_path = ctx.lake("_ops", "ingest_log")
    if not delta_exists(log_path):
        return False
    log = read_delta(log_path)
    return bool(pc.any(pc.equal(log["source_sha256"], sha)).as_py())


def read_raw_csv(csv_path: str | Path, columns: list[str]) -> pa.Table:
    """Read every field as text so nothing is changed on the way in (bronze = as received)."""
    convert = pacsv.ConvertOptions(column_types={c: pa.string() for c in columns}, strings_can_be_null=False)
    return pacsv.read_csv(csv_path, convert_options=convert)


def ingest_bronze(ctx: RunContext) -> dict:
    src = ctx.state["source"]
    bronze_path = ctx.lake("bronze", "hmda_lar")
    if not ctx.force and already_ingested(ctx, src["csv_sha256"]):
        ctx.state["bronze"] = {"skipped": True, "reason": "same file already ingested (idempotent re-run)"}
        ctx.log("bronze_skipped", sha256=src["csv_sha256"])
        return ctx.state["bronze"]

    columns = [c["name"] for c in ctx.schema["columns"]]
    raw = read_raw_csv(ctx.root / src["csv_path"], columns)
    n = raw.num_rows
    if n != ctx.cfg["source"]["expected_rows"]:
        raise SourceIntegrityError(f"row count {n} does not match expected count {ctx.cfg['source']['expected_rows']}")
    now = utc_now()
    raw = raw.append_column("_row_id", pa.array(range(1, n + 1), pa.int64()))
    raw = raw.append_column("_source_file", pa.array([Path(src["csv_path"]).name] * n))
    raw = raw.append_column("_source_sha256", pa.array([src["csv_sha256"]] * n))
    raw = raw.append_column("_run_id", pa.array([ctx.run_id] * n))
    raw = raw.append_column("_ingested_at", pa.array([now] * n))

    if ctx.force and delta_exists(bronze_path):
        mode = "overwrite"  # forced rebuild replaces the landed copy instead of duplicating it
    else:
        mode = "append" if delta_exists(bronze_path) else "overwrite"
    version = write_delta(bronze_path, raw, mode=mode, run_id=ctx.run_id, description="Raw filing as received")
    log_row = pa.table({"run_id": [ctx.run_id], "source_file": [Path(src["csv_path"]).name],
                        "source_sha256": [src["csv_sha256"]], "rows": [n], "ingested_at": [now],
                        "bronze_version": [version]})
    write_delta(ctx.lake("_ops", "ingest_log"), log_row,
                mode="append" if delta_exists(ctx.lake("_ops", "ingest_log")) else "overwrite", run_id=ctx.run_id)
    ctx.state["bronze"] = {"skipped": False, "rows": n, "delta_version": version, "mode": mode}
    ctx.log("bronze_written", rows=n, delta_version=version, mode=mode)
    return ctx.state["bronze"]


def load_current_bronze(ctx: RunContext) -> pa.Table:
    """The bronze rows for the file being processed in this run (latest submission only)."""
    table = read_delta(ctx.lake("bronze", "hmda_lar"))
    mask = pc.equal(table["_source_sha256"], ctx.state["source"]["csv_sha256"])
    return table.filter(mask)
