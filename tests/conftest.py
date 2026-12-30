"""Shared fixtures: a throwaway copy of the project wired to the small real-data sample."""
from __future__ import annotations

import shutil
from pathlib import Path

import pytest
import yaml

REPO = Path(__file__).resolve().parents[1]
FIXTURES = Path(__file__).parent / "fixtures"
SAMPLE_ZIP = FIXTURES / "hmda_2017_nj_sample.zip"
SAMPLE_CSV = "hmda_2017_nj_sample.csv"
SAMPLE_SHA256 = "37991cb530405b896f88acadc1480e543fde73036b7cbb6139e2eedcf31dff62"
SAMPLE_ROWS = 2811


def make_project(root: Path, **overrides) -> Path:
    """Copy config and SQL into `root`, point the source at the sample, apply overrides."""
    shutil.copytree(REPO / "config", root / "config")
    shutil.copytree(REPO / "sql", root / "sql")
    (root / "data" / "raw").mkdir(parents=True)
    shutil.copy(SAMPLE_ZIP, root / "data" / "raw" / SAMPLE_ZIP.name)
    cfg = yaml.safe_load((root / "config" / "pipeline.yaml").read_text())
    cfg["source"].update({"zip_path": f"data/raw/{SAMPLE_ZIP.name}", "csv_name": SAMPLE_CSV,
                          "expected_csv_sha256": SAMPLE_SHA256, "expected_rows": SAMPLE_ROWS,
                          "mirror_url": "file:///nonexistent"})
    cfg["run"]["backoff_seconds"] = 0
    for dotted, value in overrides.items():
        section, key = dotted.split("__")
        cfg[section][key] = value
    (root / "config" / "pipeline.yaml").write_text(yaml.safe_dump(cfg, sort_keys=False))
    return root


@pytest.fixture
def project(tmp_path: Path) -> Path:
    return make_project(tmp_path)


@pytest.fixture(scope="session")
def completed_run(tmp_path_factory):
    """One full pipeline run on the sample, shared by the read-only end-to-end tests."""
    from mortgage_pipeline.common import RunContext
    from mortgage_pipeline.orchestrate import run_pipeline

    root = make_project(tmp_path_factory.mktemp("e2e"))
    ctx = RunContext(root=root)
    manifest = run_pipeline(ctx=ctx)
    return root, ctx, manifest
