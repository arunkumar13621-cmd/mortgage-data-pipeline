"""Step 4: run every edit check on the landed filing and record the results."""
from __future__ import annotations

from dataclasses import dataclass

import pyarrow as pa

from .common import RunContext, connect, delta_exists, write_delta

SOURCE_COLUMNS_KEY = "columns"


@dataclass
class Rule:
    id: str
    category: str
    severity: str
    fields: list
    description: str
    source: str
    fail_sql: str | None = None
    special: str | None = None


def _sql_list(values) -> str:
    return ", ".join(f"'{v}'" for v in values)


def build_rules(schema: dict, edits: dict) -> list[Rule]:
    """Generated code-list and length checks from the schema, plus the hand-written rules."""
    rules: list[Rule] = []
    code_sets = schema["code_sets"]
    for col in schema["columns"]:
        name = col["name"]
        if col.get("code_set"):
            codes = _sql_list(code_sets[col["code_set"]].keys())
            required = col.get("required", False)
            cond = f"(not blank({name}) and trim({name}) not in ({codes}))"
            if required:
                cond = f"blank({name}) or " + cond
            rules.append(Rule(id=f"D-{name}", category="validity", severity="error", fields=[name],
                              description=f"{name} must be one of the codes on the 2017 code sheet"
                              + (" and is required" if required else ""),
                              source="CODES2017", fail_sql=cond))
        if col.get("max_len") and col["type"] in ("id", "code", "geo", "year"):
            rules.append(Rule(id=f"L-{name}", category="syntactical", severity="error", fields=[name],
                              description=f"{name} may be at most {col['max_len']} characters",
                              source="FORMAT2017", fail_sql=f"length(trim({name})) > {col['max_len']}"))
    for r in edits["row_rules"]:
        rules.append(Rule(id=r["id"], category=r["category"], severity=r["severity"], fields=r["fields"],
                          description=r["description"], source=r["source"], fail_sql=r.get("fail_sql"),
                          special=r.get("special")))
    ids = [r.id for r in rules]
    dupes = {i for i in ids if ids.count(i) > 1}
    if dupes:
        raise ValueError(f"duplicate rule ids: {sorted(dupes)}")
    return rules


def evaluate_rules(con, rules: list[Rule], source_columns: list[str]) -> tuple[pa.Table, pa.Table]:
    """Return (row_failures, rule_summary) for a table registered in `con` as `bronze`."""
    total = con.execute("select count(*) from bronze").fetchone()[0]
    con.execute("create or replace temp table failures (_row_id bigint, rule_id varchar, severity varchar)")
    summary = []
    for rule in rules:
        if rule.special == "duplicate_rows":
            cols = ", ".join(source_columns)
            sql = (f"insert into failures select _row_id, '{rule.id}', '{rule.severity}' from ("
                   f"select _row_id, count(*) over (partition by {cols}) as copies from bronze) where copies > 1")
        else:
            sql = (f"insert into failures select _row_id, '{rule.id}', '{rule.severity}' "
                   f"from bronze where coalesce(({rule.fail_sql}), false)")
        before = con.execute("select count(*) from failures").fetchone()[0]
        con.execute(sql)
        failed = con.execute("select count(*) from failures").fetchone()[0] - before
        summary.append({"rule_id": rule.id, "category": rule.category, "severity": rule.severity,
                        "fields": ",".join(rule.fields), "description": rule.description,
                        "source": rule.source, "rows_checked": total, "rows_failed": failed,
                        "fail_rate": round(failed / total, 6) if total else 0.0})
    failures = con.execute("select * from failures order by _row_id, rule_id").to_arrow_table()
    return failures, pa.Table.from_pylist(summary)


def evaluate_macro_rules(con, edits: dict) -> pa.Table:
    rows = []
    for m in edits.get("macro_rules", []):
        res = con.execute(f"select *, coalesce(({m['fail_sql']}), false) as failed from ({m['sql']})").fetchall()
        cols = [d[0] for d in con.description]
        for r in res:
            rec = dict(zip(cols, r))
            rows.append({"rule_id": m["id"], "respondent_id": rec["respondent_id"], "agency_code": rec["agency_code"],
                         "loans_in_scope": int(rec["loans_in_scope"]), "share_sold": float(rec["share_sold"]),
                         "failed": bool(rec["failed"]), "description": m["description"], "source": m["source"]})
    schema = pa.schema([("rule_id", pa.string()), ("respondent_id", pa.string()), ("agency_code", pa.string()),
                        ("loans_in_scope", pa.int64()), ("share_sold", pa.float64()), ("failed", pa.bool_()),
                        ("description", pa.string()), ("source", pa.string())])
    return pa.Table.from_pylist(rows, schema=schema)


def run_edits(ctx: RunContext, bronze: pa.Table) -> dict:
    con = connect()
    con.register("bronze_arrow", bronze)
    con.execute("create temp table bronze as select * from bronze_arrow")
    source_columns = [c["name"] for c in ctx.schema[SOURCE_COLUMNS_KEY]]
    rules = build_rules(ctx.schema, ctx.edits)
    failures, summary = evaluate_rules(con, rules, source_columns)
    macro = evaluate_macro_rules(con, ctx.edits)

    run_col = lambda t: t.append_column("run_id", pa.array([ctx.run_id] * t.num_rows, pa.string()))
    summary, macro = run_col(summary), run_col(macro)
    v_sum = write_delta(ctx.lake("_dq", "rule_results"), summary,
                        mode="append" if delta_exists(ctx.lake("_dq", "rule_results")) else "overwrite", run_id=ctx.run_id)
    v_fail = write_delta(ctx.lake("_dq", "row_failures"), run_col(failures), mode="overwrite", run_id=ctx.run_id)
    v_mac = write_delta(ctx.lake("_dq", "macro_results"), macro,
                        mode="append" if delta_exists(ctx.lake("_dq", "macro_results")) else "overwrite", run_id=ctx.run_id)

    con.register("failures_arrow", failures)
    counts = con.execute("""
        select count(distinct _row_id) filter (where severity = 'error') as error_rows,
               count(distinct _row_id) filter (where severity = 'quality') as quality_rows
        from failures_arrow""").fetchone()
    result = {"rules_run": len(rules), "macro_rules_run": len(ctx.edits.get("macro_rules", [])),
              "error_rows": counts[0], "quality_flagged_rows": counts[1],
              "rules_with_failures": int(sum(1 for r in summary.to_pylist() if r["rows_failed"] > 0)),
              "macro_failures": int(sum(1 for r in macro.to_pylist() if r["failed"])),
              "delta_versions": {"rule_results": v_sum, "row_failures": v_fail, "macro_results": v_mac}}
    ctx.state["edits"] = result
    ctx.state["_failures"] = failures
    ctx.state["_rule_summary"] = summary
    ctx.log("edits_complete", **{k: v for k, v in result.items() if k != "delta_versions"})
    return result
