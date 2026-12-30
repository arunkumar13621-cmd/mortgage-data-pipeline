"""Step 11: lineage and the run manifest.

Lineage is written as OpenLineage-style run events (an open standard that lineage
tools can read). The run manifest records what was read, what was written (with
Delta table versions), what every check found, and how long each step took.
"""
from __future__ import annotations

import json
import uuid

import pyarrow as pa

from .common import RunContext, delta_exists, sha256_file, utc_now, write_delta

PRODUCER = "https://github.com/arunkumar13621-cmd/mortgage-filing-pipeline"
SCHEMA_URL = "https://openlineage.io/spec/2-0-2/OpenLineage.json#/$defs/RunEvent"

RENAMED = {
    "application_key": ["_row_id"], "source_sha256": ["_source_sha256"],
    "lender_key": ["respondent_id", "agency_code"],
    "loan_amount_usd": ["loan_amount_000s"], "applicant_income_usd": ["applicant_income_000s"],
    "county_fips": ["state_code", "county_code"],
    "tract_geoid": ["state_code", "county_code", "census_tract_number"],
    "tract_population": ["population"], "tract_minority_pct": ["minority_population"],
    "area_median_family_income": ["hud_median_family_income"], "tract_to_area_income_pct": ["tract_to_msamd_income"],
    "tract_owner_occupied_units": ["number_of_owner_occupied_units"],
    "tract_1_to_4_family_units": ["number_of_1_to_4_family_units"],
    "is_application": ["action_taken"], "is_decision": ["action_taken"], "is_denied": ["action_taken"],
    "is_originated": ["action_taken"], "is_purchased": ["action_taken"], "is_sold": ["purchaser_type"],
    "is_natural_person": ["applicant_sex"], "has_co_applicant": ["co_applicant_ethnicity"],
    "loan_to_income": ["loan_amount_000s", "applicant_income_000s"],
    "race_ethnicity_group": ["applicant_ethnicity", "applicant_race_1", "applicant_race_2"],
}

GOLD_METRICS = {
    "mart_lender_summary": {"denial_rate_pct": ["action_taken"], "share_sold_pct": ["action_taken", "purchaser_type"],
                            "flagged_pct": ["dq_status"]},
    "mart_denial_by_group": {"denial_rate_pct": ["action_taken", "race_ethnicity_group", "loan_type", "loan_purpose",
                                                 "lien_status", "owner_occupancy", "property_type"]},
    "mart_market_summary": {"denial_rate_pct": ["action_taken", "loan_purpose", "loan_type"],
                            "originated_amount_000s": ["loan_amount_000s", "action_taken"]},
}


def _ds(namespace: str, name: str, facets: dict | None = None) -> dict:
    return {"namespace": namespace, "name": name, "facets": facets or {}}


def _col_lineage(mapping: dict[str, list[str]], ns: str, name: str) -> dict:
    return {"columnLineage": {"fields": {
        out: {"inputFields": [{"namespace": ns, "name": name, "field": f} for f in ins]}
        for out, ins in mapping.items()}}}


def build_lineage(ctx: RunContext) -> list[dict]:
    run_uuid = str(uuid.uuid5(uuid.NAMESPACE_URL, ctx.run_id))
    lake_ns = "delta://" + ctx.cfg["lakehouse"]["root"]
    src = ctx.state["source"]

    def event(job: str, inputs: list, outputs: list) -> dict:
        return {"eventType": "COMPLETE", "eventTime": utc_now(), "producer": PRODUCER, "schemaURL": SCHEMA_URL,
                "run": {"runId": run_uuid, "facets": {"pipeline_run": {"run_id": ctx.run_id}}},
                "job": {"namespace": ctx.cfg["pipeline_name"], "name": job}, "inputs": inputs, "outputs": outputs}

    source_cols = [c["name"] for c in ctx.schema["columns"]]
    silver_cols = ctx.state["_silver"].column_names
    silver_map = {c: RENAMED.get(c, [c] if c in source_cols else []) for c in silver_cols}
    silver_map["dq_status"] = ["rule_id"]
    silver_map["quality_rules"] = ["rule_id"]

    events = [
        event("verify_source", [_ds("file", src["zip_path"].split("/")[-1], {"checksum": {"sha256": src["zip_sha256"]}})],
              [_ds("file", src["csv_path"].split("/")[-1], {"checksum": {"sha256": src["csv_sha256"], "verified": True}})]),
        event("ingest_bronze", [_ds("file", src["csv_path"].split("/")[-1])],
              [_ds(lake_ns, "bronze/hmda_lar", _col_lineage({c: [c] for c in source_cols}, "file",
                                                             src["csv_path"].split("/")[-1]))]),
        event("run_edits", [_ds(lake_ns, "bronze/hmda_lar")],
              [_ds(lake_ns, "_dq/rule_results"), _ds(lake_ns, "_dq/row_failures"), _ds(lake_ns, "_dq/macro_results")]),
        event("build_silver", [_ds(lake_ns, "bronze/hmda_lar"), _ds(lake_ns, "_dq/row_failures")],
              [_ds(lake_ns, "silver/hmda_lar",
                   {**_col_lineage({k: v for k, v in silver_map.items() if k not in ("dq_status", "quality_rules")},
                                   lake_ns, "bronze/hmda_lar")}),
               _ds(lake_ns, "quarantine/hmda_lar")]),
        event("build_gold", [_ds(lake_ns, "silver/hmda_lar")],
              [_ds(lake_ns, f"gold/{t}", _col_lineage(m, lake_ns, "silver/hmda_lar")) for t, m in GOLD_METRICS.items()]
              + [_ds(lake_ns, f"gold/{t}") for t in ctx.state.get("gold", {}).get("tables", {}) if t not in GOLD_METRICS]),
    ]
    out = ctx.root / "docs" / "lineage_events.json"
    out.write_text(json.dumps(events, indent=2), encoding="utf-8")
    ctx.state["lineage"] = {"events": len(events), "file": "docs/lineage_events.json",
                            "silver_columns_traced": sum(1 for v in silver_map.values() if v)}
    ctx.log("lineage_written", **ctx.state["lineage"])
    return events


def write_manifest(ctx: RunContext, status: str, error: str | None = None) -> dict:
    cfg_hashes = {p: sha256_file(ctx.root / p) for p in
                  ("config/pipeline.yaml", "config/schema.yaml", "config/edits.yaml", "sql/gold.sql")}
    public_state = {k: v for k, v in ctx.state.items() if not k.startswith("_")}
    manifest = {"run_id": ctx.run_id, "pipeline": ctx.cfg["pipeline_name"],
                "pipeline_version": ctx.cfg["pipeline_version"], "status": status, "error": error,
                "finished_at": utc_now(), "config_sha256": cfg_hashes, **public_state}
    text = json.dumps(manifest, indent=2, default=str)
    ctx.out("run_manifest.json").write_text(text, encoding="utf-8")
    mdir = ctx.root / ctx.cfg["lakehouse"]["root"] / "_ops" / "manifests"
    mdir.mkdir(parents=True, exist_ok=True)
    (mdir / f"{ctx.run_id}.json").write_text(text, encoding="utf-8")

    silver = ctx.state.get("silver", {})
    i64 = lambda v: pa.array([v], pa.int64())
    hist = pa.table({"run_id": [ctx.run_id], "status": [status], "finished_at": [manifest["finished_at"]],
                     "silver_rows": i64(silver.get("silver_rows")), "quarantine_rows": i64(silver.get("quarantine_rows")),
                     "flagged_rows": i64(silver.get("flagged_rows")), "error": [error or ""]})
    path = ctx.lake("_ops", "run_history")
    write_delta(path, hist, mode="append" if delta_exists(path) else "overwrite", run_id=ctx.run_id)
    return manifest
