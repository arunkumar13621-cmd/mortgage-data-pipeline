# Runbook

How to run, schedule, check and recover the mortgage filing pipeline.

## Run

```bash
PYTHONPATH=src python -m mortgage_pipeline run          # normal run
PYTHONPATH=src python -m mortgage_pipeline run --force  # reload a file that was already ingested
PYTHONPATH=src python -m mortgage_pipeline status       # last run: status, counts, reconciliation
```

Exit code 0 means the run succeeded and gold was published. Exit code 1 means it failed; nothing downstream of the failed task was published.

## Schedule

The pipeline is safe to run on a schedule because re-running the same file does nothing to bronze (the file's SHA-256 is checked against `_ops/ingest_log`). Example cron entry, daily at 06:10:

```
10 6 * * * cd /opt/mortgage-filing-pipeline && PYTHONPATH=src python -m mortgage_pipeline run >> logs/cron.log 2>&1
```

## Daily check

1. `status` shows `succeeded`.
2. `outputs/run_manifest.json`: every task is `ok`; `reconciliation.all_passed` is `true`.
3. `monitoring.error_rate` is under `max_error_rate` and `quality_flag_rate` is under `max_quality_flag_rate` (both in `config/pipeline.yaml`).
4. New rows in `mart_dq_followup` are passed to the data steward for follow-up with the filer.

## When a run fails

Every failure is in `logs/<run_id>.jsonl` as a `task_failed` event, and the manifest is written with `status: failed` and the error.

| Error | What it means | What to do |
|---|---|---|
| `SourceIntegrityError: checksum mismatch` | The file is not the one expected (changed, truncated or replaced). | Do not force it through. Confirm the file with the source. If it is a legitimate new version, update `expected_csv_sha256` and `expected_rows` in config, with a note in the change log. |
| `SourceIntegrityError: row count` | The file has a different number of rows than the control total. | Same as above. A partial download is the usual cause: delete the zip and run again. |
| `SchemaDriftError: missing columns` | A column was renamed or removed. | Compare the header with `config/schema.yaml`. Update the schema only if the layout really changed, then re-run the tests. |
| `error rate ... exceeds limit` | Too many rows failed error-level checks; gold was not published. | Open `lakehouse/_dq/rule_results` (or `outputs/rule_results.csv`) to see which check jumped. Check the quarantined rows' `failed_error_rules`. Fix at the source; do not raise the limit to get a run through. |
| `reconciliation failed: ...` | Rows or dollars were lost or duplicated between layers. | Treat as a pipeline bug. The failed check names the layer. Do not publish. Add a test that reproduces it. |
| `task_attempt_failed` then success | A transient problem (for example the download) was retried with backoff. | No action unless it repeats. |

## Recover a previous version

Every table is a Delta table and every commit records the run id that wrote it.

```bash
PYTHONPATH=src python -m mortgage_pipeline history silver/hmda_lar
```

```python
from deltalake import DeltaTable
DeltaTable("lakehouse/silver/hmda_lar", version=0).to_pandas()   # read an earlier version
DeltaTable("lakehouse/silver/hmda_lar").restore(0)                 # roll the table back
```

## Change a check

1. Edit `config/edits.yaml` (never the Python code). Give the rule an id, severity, source and `fail_sql`.
2. Add a case to `tests/test_rules.py`: a real row with one field broken that the new rule must catch.
3. Run `python -m pytest`. CI runs the same tests on every push.
4. Note the change in `CHANGELOG.md`.

## Contacts and access

- Data steward: reads quarantine, `_dq` and `_ops`; owns follow-up with filers.
- Market analyst: `v_lar_market_analyst` only (no demographics, income or tract).
- Fair-lending analyst: `v_lar_fair_lending_analyst`.

See `access_policy.md`.
