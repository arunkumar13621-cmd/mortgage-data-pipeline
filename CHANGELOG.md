# Changelog

## 1.1.0

- dbt project (dbt-core with dbt-duckdb) that builds the core star schema from the silver table: one staging view, four mart tables and 22 data tests (keys, accepted values, relationships, row and dollar reconciliation, small-cell suppression).
- Two tests that run `dbt build`, including one that confirms a duplicated application fails the build. 33 tests in total.

## 1.0.0

- Source verification: SHA-256 and row count checked before loading; download if missing.
- Schema check against the 2017 LAR record layout (78 columns).
- Bronze, silver, quarantine and gold layers as Delta tables; DuckDB warehouse with role-based views.
- 102 row-level checks (code lists and field lengths generated from the schema; 20 official 2017 validity edits; official quality edits Q039 and Q066; pipeline checks C, W, F, N) and the official lender-level edit Q074.
- Reconciliation of rows, rows by action, loan dollars, lenders and keys, before and after gold.
- Circuit breaker on the error rate; failed runs write a manifest and publish nothing.
- Idempotent re-runs keyed on the file checksum; `--force` to reload.
- Column classification, role-based views, small-cell suppression, generated data dictionary and access policy.
- OpenLineage-style lineage events with column lineage; run manifest; run history; run id on every Delta commit.
- Paper comparison (Avery, Brevoort and Canner 2007) and a fair-lending screen with lender fixed effects.
- 31 tests and a CI workflow.
