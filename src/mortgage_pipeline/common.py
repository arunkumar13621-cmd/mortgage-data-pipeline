"""Shared helpers: config loading, hashing, structured logging, DuckDB and Delta access."""
from __future__ import annotations

import hashlib
import json
import os
import time
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path

import warnings

import duckdb
import pyarrow as pa
import yaml
from deltalake import DeltaTable, write_deltalake

ROOT = Path(__file__).resolve().parents[2]

# DuckDB 2.x warns that Arrow output from execute() makes one extra copy; the tables here
# are small enough that the simpler, consistent execute() API is the better trade-off.
warnings.filterwarnings("ignore", message="Arrow output on a DB-API result")


def load_yaml(path: str | Path) -> dict:
    with open(ROOT / path if not Path(path).is_absolute() else path, encoding="utf-8") as f:
        return yaml.safe_load(f)


def sha256_file(path: str | Path, chunk: int = 1 << 20) -> str:
    """Streamed SHA-256 so large files are never loaded into memory at once."""
    h = hashlib.sha256()
    with open(path, "rb") as f:
        while block := f.read(chunk):
            h.update(block)
    return h.hexdigest()


def sha256_text(text: str) -> str:
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


def utc_now() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


@dataclass
class RunContext:
    """Everything one pipeline run needs: settings, ids, paths and a JSON-lines log."""
    config_path: str = "config/pipeline.yaml"
    force: bool = False
    root: Path = ROOT
    cfg: dict = field(default_factory=dict)
    schema: dict = field(default_factory=dict)
    edits: dict = field(default_factory=dict)
    run_id: str = ""
    state: dict = field(default_factory=dict)

    def __post_init__(self):
        self.cfg = load_yaml(self.root / self.config_path)
        self.schema = load_yaml(self.root / "config/schema.yaml")
        self.edits = load_yaml(self.root / "config/edits.yaml")
        if not self.run_id:
            stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
            self.run_id = f"run-{stamp}-{os.getpid() % 10000:04d}"
        (self.root / self.cfg["run"]["log_dir"]).mkdir(parents=True, exist_ok=True)
        (self.root / self.cfg["run"]["output_dir"]).mkdir(parents=True, exist_ok=True)
        self.log_path = self.root / self.cfg["run"]["log_dir"] / f"{self.run_id}.jsonl"

    # ---- paths -------------------------------------------------------------
    def lake(self, *parts: str) -> str:
        return str(self.root / self.cfg["lakehouse"]["root"] / Path(*parts))

    def out(self, *parts: str) -> Path:
        return self.root / self.cfg["run"]["output_dir"] / Path(*parts)

    # ---- logging -----------------------------------------------------------
    def log(self, event: str, level: str = "INFO", **fields) -> None:
        record = {"ts": utc_now(), "run_id": self.run_id, "level": level, "event": event, **fields}
        line = json.dumps(record, default=str)
        with open(self.log_path, "a", encoding="utf-8") as f:
            f.write(line + "\n")
        print(line, flush=True)


def connect(db_path: str | None = None) -> duckdb.DuckDBPyConnection:
    """DuckDB connection with the helper macros used by the edit rules."""
    con = duckdb.connect(db_path or ":memory:")
    con.execute("create or replace macro blank(x) as (x is null or trim(x) = '')")
    con.execute("create or replace macro num(x) as try_cast(nullif(trim(x), '') as double)")
    return con


def delta_exists(path: str) -> bool:
    return os.path.isdir(os.path.join(path, "_delta_log"))


def read_delta(path: str) -> pa.Table:
    return DeltaTable(path).to_pyarrow_dataset().to_table()


def write_delta(path: str, table: pa.Table, mode: str = "overwrite", run_id: str | None = None,
                description: str | None = None) -> int:
    """Write a Delta table and return its new version number (for the run manifest).
    The run id is stored in the commit metadata, so every table version can be traced
    back to the pipeline run that wrote it."""
    from deltalake import CommitProperties

    props = CommitProperties(custom_metadata={"run_id": run_id or "", "writer": "mortgage-pipeline"})
    write_deltalake(path, table, mode=mode, schema_mode="overwrite" if mode == "overwrite" else "merge",
                    description=description, commit_properties=props)
    return DeltaTable(path).version()


def retry(fn, retries: int, backoff: float, ctx: RunContext, name: str):
    """Run fn with retries and exponential backoff; log every attempt."""
    attempt = 0
    while True:
        attempt += 1
        try:
            return fn()
        except Exception as exc:  # noqa: BLE001 - we re-raise after logging
            ctx.log("task_attempt_failed", level="WARN", task=name, attempt=attempt, error=repr(exc))
            if attempt > retries:
                raise
            time.sleep(backoff * (2 ** (attempt - 1)))
