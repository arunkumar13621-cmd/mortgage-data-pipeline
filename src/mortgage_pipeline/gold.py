"""Step 8: publish the gold layer (star schema + marts) as Delta tables and in a DuckDB warehouse."""
from __future__ import annotations

import os
import re

import pyarrow as pa
import pyarrow.csv as pacsv

from .common import ROOT, RunContext, connect, write_delta


def load_named_queries(path: str | os.PathLike = ROOT / "sql" / "gold.sql") -> dict[str, str]:
    text = open(path, encoding="utf-8").read()
    parts = re.split(r"^-- name:\s*(\w+)\s*$", text, flags=re.M)
    return {parts[i]: parts[i + 1].strip().rstrip(";") for i in range(1, len(parts), 2)}


def dim_code_table(schema: dict) -> pa.Table:
    rows = [{"code_set": cs, "code": int(code), "label": label}
            for cs, codes in schema["code_sets"].items() for code, label in codes.items()]
    return pa.Table.from_pylist(rows)


def build_gold(ctx: RunContext) -> dict:
    min_cell = ctx.cfg["privacy"]["min_cell_size"]
    con = connect()
    con.register("silver", ctx.state["_silver"])
    con.register("quarantine", ctx.state["_quarantine"])
    tables: dict[str, pa.Table] = {"dim_code": dim_code_table(ctx.schema)}
    for name, sql in load_named_queries(ctx.root / "sql" / "gold.sql").items():
        result = con.execute(sql.replace("{min_cell}", str(min_cell))).to_arrow_table()
        con.register(name, result)
        tables[name] = result

    versions = {name: write_delta(ctx.lake("gold", name), t, run_id=ctx.run_id) for name, t in tables.items()}

    # Warehouse copy for BI tools and ad hoc SQL
    wh_path = ctx.root / ctx.cfg["lakehouse"]["warehouse_db"]
    if wh_path.exists():
        wh_path.unlink()
    wh = connect(str(wh_path))
    for name, t in tables.items():
        wh.register(f"{name}_arrow", t)
        wh.execute(f"create table {name} as select * from {name}_arrow")
    wh.close()

    marts_dir = ctx.out("marts")
    marts_dir.mkdir(parents=True, exist_ok=True)
    for name, t in tables.items():
        if name.startswith("mart_") or name.startswith("dim_lender") or name == "dim_code":
            pacsv.write_csv(t.drop_columns([c for c in t.column_names if c == "quality_rules"]),
                            marts_dir / f"{name}.csv")

    counts = {"fact_rows": tables["fact_lar"].num_rows,
              "market_summary_records": int(sum(tables["mart_market_summary"]["records"].to_pylist())),
              "lender_summary_records": int(sum(tables["mart_lender_summary"]["records"].to_pylist())),
              "tables": {n: t.num_rows for n, t in tables.items()}}
    ctx.state["gold_counts"] = counts
    ctx.state["gold"] = {"delta_versions": versions, "warehouse": str(wh_path.relative_to(ctx.root)), **counts}
    ctx.state["_gold"] = tables
    ctx.log("gold_written", tables=counts["tables"])
    return ctx.state["gold"]
