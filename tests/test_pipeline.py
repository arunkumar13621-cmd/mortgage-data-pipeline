"""End-to-end and failure-path tests on the real-data sample."""
from __future__ import annotations

import json
import zipfile

import duckdb
import pytest

from mortgage_pipeline.common import RunContext, read_delta
from mortgage_pipeline.ingest import SourceIntegrityError
from mortgage_pipeline.orchestrate import run_pipeline
from mortgage_pipeline.schema_check import SchemaDriftError

from conftest import SAMPLE_CSV, SAMPLE_ROWS, make_project


# ---------------------------------------------------------------- happy path
def test_run_succeeds_and_every_row_is_accounted_for(completed_run):
    root, ctx, manifest = completed_run
    assert manifest["status"] == "succeeded"
    s = ctx.state["silver"]
    assert s["silver_rows"] + s["quarantine_rows"] == SAMPLE_ROWS
    assert s["quarantine_rows"] >= 4            # the sample includes real rows with no loan amount
    assert s["flagged_rows"] > 0
    assert ctx.state["reconciliation"]["all_passed"]
    assert {c["check"] for c in ctx.state["reconciliation"]["checks"]} >= {
        "bronze rows = silver rows + quarantined rows", "total loan amount ($000s) preserved",
        "gold fact rows = silver rows"}


def test_quarantined_rows_keep_their_reasons(completed_run):
    root, ctx, _ = completed_run
    q = read_delta(ctx.lake("quarantine", "hmda_lar")).to_pylist()
    assert q and all(r["failed_error_rules"] for r in q)
    assert all("C01" in r["failed_error_rules"] for r in q if r["loan_amount_000s"].strip() == "")
    con = duckdb.connect(str(root / ctx.cfg["lakehouse"]["warehouse_db"]), read_only=True)
    held = con.execute("select sum(rows_affected) from mart_dq_followup where severity = 'error'").fetchone()[0]
    assert held >= len(q)  # every quarantined row shows up in the filer follow-up list


def test_market_analyst_view_hides_sensitive_columns(completed_run):
    root, ctx, _ = completed_run
    con = duckdb.connect(str(root / ctx.cfg["lakehouse"]["warehouse_db"]), read_only=True)
    market = {r[0] for r in con.execute("describe v_lar_market_analyst").fetchall()}
    full = {r[0] for r in con.execute("describe v_lar_fair_lending_analyst").fetchall()}
    hidden = {"applicant_race_1", "applicant_ethnicity", "applicant_sex", "applicant_income_000s",
              "census_tract_number", "tract_geoid", "race_ethnicity_group", "loan_to_income"}
    assert hidden <= full
    assert not (hidden & market)


def test_small_cells_are_suppressed(completed_run):
    root, ctx, _ = completed_run
    min_cell = ctx.cfg["privacy"]["min_cell_size"]
    con = duckdb.connect(str(root / ctx.cfg["lakehouse"]["warehouse_db"]), read_only=True)
    leaks = con.execute(f"select count(*) from mart_lender_summary "
                        f"where decisions < {min_cell} and denial_rate_pct is not null").fetchone()[0]
    leaks += con.execute(f"select count(*) from mart_market_summary "
                         f"where decisions < {min_cell} and denial_rate_pct is not null").fetchone()[0]
    assert leaks == 0


def test_lineage_and_manifest_are_written(completed_run):
    root, ctx, manifest = completed_run
    events = json.loads((root / "docs" / "lineage_events.json").read_text())
    assert [e["job"]["name"] for e in events][-1] == "build_gold"
    silver_event = next(e for e in events if e["job"]["name"] == "build_silver")
    facet = silver_event["outputs"][0]["facets"]["columnLineage"]["fields"]
    assert facet["loan_amount_usd"]["inputFields"][0]["field"] == "loan_amount_000s"
    saved = json.loads((root / "outputs" / "run_manifest.json").read_text())
    assert saved["run_id"] == ctx.run_id and saved["source"]["checksum_verified"]
    assert all(t["status"] == "ok" for t in saved["tasks"])


def test_delta_commits_carry_the_run_id(completed_run):
    from deltalake import DeltaTable
    root, ctx, _ = completed_run
    history = list(DeltaTable(ctx.lake("silver", "hmda_lar")).history())
    assert history[0].get("run_id") == ctx.run_id


# ---------------------------------------------------------------- re-runs
def test_rerun_with_same_file_does_not_duplicate_bronze(project):
    run_pipeline(ctx=RunContext(root=project))
    ctx2 = RunContext(root=project)
    run_pipeline(ctx=ctx2)
    assert ctx2.state["bronze"]["skipped"] is True
    assert read_delta(ctx2.lake("bronze", "hmda_lar")).num_rows == SAMPLE_ROWS
    ctx3 = RunContext(root=project, force=True)
    run_pipeline(ctx=ctx3)
    assert read_delta(ctx3.lake("bronze", "hmda_lar")).num_rows == SAMPLE_ROWS
    history = read_delta(ctx3.lake("_ops", "run_history")).to_pylist()
    assert [h["status"] for h in history] == ["succeeded"] * 3


# ---------------------------------------------------------------- failure paths
def test_tampered_file_is_rejected_before_loading(project):
    zip_path = project / "data" / "raw" / "hmda_2017_nj_sample.zip"
    with zipfile.ZipFile(zip_path) as zf:
        text = zf.read(SAMPLE_CSV).decode("utf-8")
    with zipfile.ZipFile(zip_path, "w") as zf:
        zf.writestr(SAMPLE_CSV, text.replace(",", ";", 1))  # one changed byte
    ctx = RunContext(root=project)
    with pytest.raises(SourceIntegrityError):
        run_pipeline(ctx=ctx)
    assert json.loads((project / "outputs" / "run_manifest.json").read_text())["status"] == "failed"
    assert not (project / "lakehouse" / "bronze").exists()


def test_renamed_column_is_caught_as_schema_drift(project):
    zip_path = project / "data" / "raw" / "hmda_2017_nj_sample.zip"
    with zipfile.ZipFile(zip_path) as zf:
        text = zf.read(SAMPLE_CSV).decode("utf-8")
    header, rest = text.split("\n", 1)
    drifted = header.replace("loan_amount_000s", "loan_amount") + "\n" + rest
    csv_path = project / "data" / "raw" / SAMPLE_CSV
    csv_path.write_text(drifted, encoding="utf-8")
    from mortgage_pipeline.schema_check import check_header
    with pytest.raises(SchemaDriftError):
        check_header(RunContext(root=project), str(csv_path))


def test_circuit_breaker_stops_publishing(tmp_path):
    root = make_project(tmp_path, monitoring__max_error_rate=0.0)
    ctx = RunContext(root=root)
    with pytest.raises(RuntimeError, match="exceeds limit"):
        run_pipeline(ctx=ctx)
    assert not (root / "lakehouse" / "gold").exists()
    assert json.loads((root / "outputs" / "run_manifest.json").read_text())["status"] == "failed"
