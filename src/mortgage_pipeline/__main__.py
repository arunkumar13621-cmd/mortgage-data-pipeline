"""Command line:
    python -m mortgage_pipeline run [--force]       run the pipeline
    python -m mortgage_pipeline status              show the last run
    python -m mortgage_pipeline history <table>     list a table's versions and the runs that wrote them
"""
from __future__ import annotations

import argparse
import json
import sys

from .common import ROOT
from .orchestrate import run_pipeline


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="mortgage_pipeline")
    sub = parser.add_subparsers(dest="cmd", required=True)
    run = sub.add_parser("run", help="run the full pipeline")
    run.add_argument("--config", default="config/pipeline.yaml")
    run.add_argument("--force", action="store_true", help="re-land the file even if it was already ingested")
    sub.add_parser("status", help="show the last run manifest")
    hist = sub.add_parser("history", help="versions of a lakehouse table, e.g. silver/hmda_lar")
    hist.add_argument("table")
    args = parser.parse_args(argv)

    if args.cmd == "history":
        from deltalake import DeltaTable
        for h in DeltaTable(str(ROOT / "lakehouse" / args.table)).history():
            print(f"v{h.get('version')}  {h.get('operation'):<6}  run={h.get('run_id', '')}  rows={h.get('operationMetrics', {}).get('num_added_rows', '')}")
        return 0

    if args.cmd == "run":
        try:
            manifest = run_pipeline(args.config, force=args.force)
        except Exception:  # details are in the log and the failed manifest
            return 1
        print(json.dumps({"status": manifest["status"], "run_id": manifest["run_id"]}))
        return 0
    path = ROOT / "outputs" / "run_manifest.json"
    if not path.exists():
        print("no runs yet")
        return 1
    m = json.loads(path.read_text())
    print(json.dumps({k: m.get(k) for k in ("run_id", "status", "finished_at", "silver", "reconciliation")}, indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(main())
