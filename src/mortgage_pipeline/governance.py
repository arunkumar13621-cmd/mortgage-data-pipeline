"""Step 9: governance. Classify every column, publish role-based views, and write the
data dictionary and access policy from configuration (so documentation never drifts
from the code)."""
from __future__ import annotations

from .common import RunContext, connect

# Classification of silver columns that are renamed or derived from the source layout.
SILVER_CLASSIFICATION = {
    "census_tract_number": "quasi_identifier", "tract_geoid": "quasi_identifier",
    "applicant_ethnicity": "sensitive_demographic", "co_applicant_ethnicity": "sensitive_demographic",
    "applicant_race_1": "sensitive_demographic", "applicant_race_2": "sensitive_demographic",
    "applicant_race_3": "sensitive_demographic", "applicant_race_4": "sensitive_demographic",
    "applicant_race_5": "sensitive_demographic", "co_applicant_race_1": "sensitive_demographic",
    "applicant_sex": "sensitive_demographic", "co_applicant_sex": "sensitive_demographic",
    "race_ethnicity_group": "sensitive_demographic",
    "applicant_income_000s": "confidential_financial", "applicant_income_usd": "confidential_financial",
    "loan_to_income": "confidential_financial",
}

ROLES = {
    "market_analyst": {"classifications": ["public"],
                       "purpose": "Market and lender activity reporting; no applicant-level demographics, income or tract"},
    "fair_lending_analyst": {"classifications": ["public", "quasi_identifier", "sensitive_demographic", "confidential_financial"],
                             "purpose": "Fair-lending and market-conduct screening; full row-level detail"},
    "data_steward": {"classifications": ["public", "quasi_identifier", "sensitive_demographic", "confidential_financial"],
                     "purpose": "Data quality follow-up; also reads quarantine and edit-result tables",
                     "extra_tables": ["quarantine/hmda_lar", "_dq/*", "_ops/*"]},
}

DERIVATIONS = {
    "application_key": "bronze._row_id (line number in the received file)",
    "lender_key": "respondent_id || '-' || agency_code",
    "loan_amount_usd": "loan_amount_000s * 1000",
    "applicant_income_usd": "applicant_income_000s * 1000",
    "county_fips": "state_code || lpad(county_code, 3, '0')",
    "tract_geoid": "state_code || lpad(county_code, 3, '0') || census tract without the dot (11-digit Census GEOID)",
    "loan_to_income": "loan_amount_000s / applicant_income_000s (income > 0)",
    "race_ethnicity_group": ("Not applicable if race 1 = 7 or ethnicity = 4; Hispanic (any race) if ethnicity = 1; "
                             "Not provided if ethnicity = 3 or race 1 = 6; Other or multiple races if race 2 is reported; "
                             "otherwise Non-Hispanic White / Black / Asian from race 1 (codes 5, 3, 2), "
                             "with codes 1 and 4 grouped as Other or multiple races"),
    "is_application": "action_taken between 1 and 5",
    "is_decision": "action_taken in (1, 2, 3)",
    "is_denied": "action_taken = 3",
    "is_sold": "purchaser_type between 1 and 9",
    "dq_status": "pass, or flagged when any quality-level edit failed",
    "quality_rules": "ids of the quality-level edits the row failed",
}


def classify(column: str, schema_lookup: dict) -> str:
    if column in SILVER_CLASSIFICATION:
        return SILVER_CLASSIFICATION[column]
    return schema_lookup.get(column, "public")


def columns_for_role(role: str, columns: list[str], schema_lookup: dict) -> list[str]:
    allowed = set(ROLES[role]["classifications"])
    return [c for c in columns if classify(c, schema_lookup) in allowed]


def apply_governance(ctx: RunContext) -> dict:
    schema_lookup = {c["name"]: c["classification"] for c in ctx.schema["columns"]}
    silver = ctx.state["_silver"]
    columns = silver.column_names

    wh = connect(str(ctx.root / ctx.cfg["lakehouse"]["warehouse_db"]))
    wh.register("silver_arrow", silver)
    wh.execute("create or replace table silver_lar as select * from silver_arrow")
    views = {}
    for role in ("market_analyst", "fair_lending_analyst"):
        cols = columns_for_role(role, columns, schema_lookup)
        wh.execute(f"create or replace view v_lar_{role} as select {', '.join(cols)} from silver_lar")
        views[role] = cols
    wh.close()

    _write_data_dictionary(ctx, columns, schema_lookup)
    _write_access_policy(ctx, views, columns, schema_lookup)
    summary = {}
    for c in columns:
        k = classify(c, schema_lookup)
        summary[k] = summary.get(k, 0) + 1
    result = {"silver_columns_by_classification": summary,
              "role_views": {r: len(v) for r, v in views.items()},
              "market_analyst_hidden": sorted(set(columns) - set(views["market_analyst"]))}
    ctx.state["governance"] = result
    ctx.log("governance_applied", **{k: v for k, v in result.items() if k != "market_analyst_hidden"})
    return result


def _write_data_dictionary(ctx: RunContext, silver_columns: list[str], schema_lookup: dict) -> None:
    code_sets = ctx.schema["code_sets"]
    lines = ["# Data dictionary", "",
             "Generated from `config/schema.yaml` and the silver table by the pipeline. Do not edit by hand.", "",
             "## Bronze: the filing as received (78 columns, all stored as text)", "",
             "| # | Column | Type | Max length | Classification | Description |", "|---|---|---|---|---|---|"]
    for i, c in enumerate(ctx.schema["columns"], 1):
        lines.append(f"| {i} | `{c['name']}` | {c['type']} | {c.get('max_len', '')} | {c['classification']} | {c['description']} |")
    lines += ["", "Bronze also carries `_row_id`, `_source_file`, `_source_sha256`, `_run_id` and `_ingested_at`.", "",
              "## Silver: typed and standardized", "",
              "| Column | Classification | How it is derived |", "|---|---|---|"]
    for c in silver_columns:
        lines.append(f"| `{c}` | {classify(c, schema_lookup)} | {DERIVATIONS.get(c, 'typed copy of the bronze field')} |")
    lines += ["", "## Code lists (2017 LAR code sheet)", ""]
    for name, codes in code_sets.items():
        lines.append(f"**{name}**: " + "; ".join(f"{k} = {v}" for k, v in codes.items()))
        lines.append("")
    (ctx.root / "docs").mkdir(exist_ok=True)
    (ctx.root / "docs" / "data_dictionary.md").write_text("\n".join(lines), encoding="utf-8")


def _write_access_policy(ctx: RunContext, views: dict, columns: list[str], schema_lookup: dict) -> None:
    lines = ["# Access policy", "", "Generated by the pipeline from the column classifications.", "",
             "| Role | Can read | Purpose |", "|---|---|---|"]
    for role, spec in ROLES.items():
        lines.append(f"| {role} | {', '.join(spec['classifications'])} | {spec['purpose']} |")
    lines += ["", "## Views in the warehouse (`lakehouse/warehouse.duckdb`)", ""]
    for role, cols in views.items():
        lines.append(f"- `v_lar_{role}`: {len(cols)} of {len(columns)} silver columns")
    hidden = sorted(set(columns) - set(views["market_analyst"]))
    lines += ["", "Columns hidden from `market_analyst`: " + ", ".join(f"`{c}`" for c in hidden), "",
              "Published marts suppress any cell with fewer than "
              f"{ctx.cfg['privacy']['min_cell_size']} records.", "",
              "DuckDB has no user accounts, so roles are enforced here through views. On a shared platform the "
              "same classification would drive column-level security on the warehouse or semantic model."]
    (ctx.root / "docs" / "access_policy.md").write_text("\n".join(lines), encoding="utf-8")
