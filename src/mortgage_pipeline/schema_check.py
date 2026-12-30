"""Step 2: compare the file's header with the expected record layout before loading."""
from __future__ import annotations

import csv

from .common import RunContext


class SchemaDriftError(RuntimeError):
    """Expected columns are missing or renamed; loading would silently lose data."""


def check_header(ctx: RunContext, csv_path: str | None = None) -> dict:
    path = csv_path or ctx.root / ctx.state["source"]["csv_path"]
    with open(path, newline="", encoding="utf-8") as f:
        header = next(csv.reader(f))
    expected = [c["name"] for c in ctx.schema["columns"]]
    missing = [c for c in expected if c not in header]
    extra = [c for c in header if c not in expected]
    order_ok = [c for c in header if c in expected] == [c for c in expected if c in header]
    result = {"expected_columns": len(expected), "found_columns": len(header),
              "missing": missing, "extra": extra, "order_matches": order_ok}
    ctx.state["schema_check"] = result
    if missing:
        ctx.log("schema_drift", level="ERROR", **result)
        raise SchemaDriftError(f"missing columns: {missing}")
    if extra or not order_ok:
        ctx.log("schema_warning", level="WARN", **result)
    else:
        ctx.log("schema_ok", **result)
    return result
