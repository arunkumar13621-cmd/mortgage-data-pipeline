"""The dbt layer: models build on the published warehouse and its data tests catch bad data."""
from __future__ import annotations

import os
import shutil
import subprocess

import duckdb
import pytest

from conftest import REPO

DBT = shutil.which("dbt")
pytestmark = pytest.mark.skipif(DBT is None, reason="dbt is not installed")


def _copy_warehouse(completed_run, tmp_path):
    root, ctx, _ = completed_run
    wh = tmp_path / "warehouse.duckdb"
    shutil.copy(root / ctx.cfg["lakehouse"]["warehouse_db"], wh)
    return wh, ctx


def _dbt_build(warehouse, tmp_path):
    env = {**os.environ, "MORTGAGE_WAREHOUSE": str(warehouse), "DBT_TARGET_PATH": str(tmp_path / "target"),
           "DBT_LOG_PATH": str(tmp_path / "logs"), "DBT_SEND_ANONYMOUS_USAGE_STATS": "false"}
    return subprocess.run([DBT, "build", "--project-dir", str(REPO / "dbt"), "--profiles-dir", str(REPO / "dbt")],
                          env=env, capture_output=True, text=True, timeout=300)


def test_dbt_models_build_and_all_data_tests_pass(completed_run, tmp_path):
    wh, ctx = _copy_warehouse(completed_run, tmp_path)
    result = _dbt_build(wh, tmp_path)
    assert result.returncode == 0, result.stdout[-3000:]
    con = duckdb.connect(str(wh), read_only=True)
    facts = con.execute("select count(*) from main_dbt.fct_applications").fetchone()[0]
    assert facts == ctx.state["silver"]["silver_rows"]


def test_dbt_catches_a_duplicated_application(completed_run, tmp_path):
    wh, _ = _copy_warehouse(completed_run, tmp_path)
    con = duckdb.connect(str(wh))
    con.execute("insert into silver_lar select * from silver_lar limit 1")
    con.close()
    result = _dbt_build(wh, tmp_path)
    assert result.returncode != 0
    assert "unique" in result.stdout and "FAIL" in result.stdout
