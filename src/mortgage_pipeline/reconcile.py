"""Step 7: control totals. Every row and every dollar received must be accounted for."""
from __future__ import annotations

import pyarrow as pa

from .common import RunContext, connect, write_delta, delta_exists


def _check(name: str, expected, actual, detail: str = "") -> dict:
    ok = expected == actual
    return {"check": name, "expected": str(expected), "actual": str(actual), "passed": bool(ok), "detail": detail}


def reconcile(ctx: RunContext, bronze: pa.Table) -> dict:
    con = connect()
    con.register("bronze", bronze)
    con.register("silver", ctx.state["_silver"])
    con.register("quarantine", ctx.state["_quarantine"])
    one = lambda sql: con.execute(sql).fetchone()[0]

    checks = []
    n_bronze = one("select count(*) from bronze")
    n_silver = one("select count(*) from silver")
    n_quar = one("select count(*) from quarantine")
    checks.append(_check("bronze rows = expected row count", ctx.cfg["source"]["expected_rows"], n_bronze,
                         "control total recorded for the source file"))
    checks.append(_check("bronze rows = silver rows + quarantined rows", n_bronze, n_silver + n_quar))

    by_action_bronze = dict(con.execute("select action_taken, count(*) from bronze group by 1").fetchall())
    by_action_after = dict(con.execute("""
        select a, sum(n) from (
            select cast(action_taken as varchar) a, count(*) n from silver group by 1
            union all select action_taken, count(*) from quarantine group by 1) group by 1""").fetchall())
    checks.append(_check("rows by action taken preserved", dict(sorted(by_action_bronze.items())),
                         {k: int(v) for k, v in sorted(by_action_after.items())}))

    amt_bronze = one("select coalesce(sum(num(loan_amount_000s)), 0) from bronze")
    amt_after = one("select coalesce(sum(loan_amount_000s), 0) from silver") + \
        one("select coalesce(sum(num(loan_amount_000s)), 0) from quarantine")
    checks.append(_check("total loan amount ($000s) preserved", int(amt_bronze), int(amt_after)))

    lenders_bronze = one("select count(distinct respondent_id || '-' || agency_code) from bronze")
    lenders_after = one("""select count(*) from (
        select lender_key from silver union select respondent_id || '-' || agency_code from quarantine)""")
    checks.append(_check("lenders preserved", lenders_bronze, lenders_after))

    keys_unique = one("select count(*) = count(distinct application_key) from silver")
    checks.append(_check("application_key unique in silver", True, bool(keys_unique)))

    if "gold_counts" in ctx.state:  # second pass after gold is built
        g = ctx.state["gold_counts"]
        checks.append(_check("gold fact rows = silver rows", n_silver, g["fact_rows"]))
        checks.append(_check("market summary records = silver rows", n_silver, g["market_summary_records"]))
        checks.append(_check("lender summary records = silver rows", n_silver, g["lender_summary_records"]))

    table = pa.Table.from_pylist([{**c, "run_id": ctx.run_id} for c in checks])
    path = ctx.lake("_dq", "reconciliation")
    write_delta(path, table, mode="append" if delta_exists(path) else "overwrite", run_id=ctx.run_id)
    passed = all(c["passed"] for c in checks)
    ctx.state["reconciliation"] = {"checks": checks, "all_passed": passed}
    ctx.log("reconciliation", all_passed=passed, failed=[c["check"] for c in checks if not c["passed"]])
    if not passed:
        raise RuntimeError("reconciliation failed: " + "; ".join(c["check"] for c in checks if not c["passed"]))
    return ctx.state["reconciliation"]
