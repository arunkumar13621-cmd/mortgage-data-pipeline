# Mortgage Filing Pipeline

A tested data pipeline that takes in a real regulatory filing, checks it against the regulator's published edit rules, holds back bad rows with their reasons, proves that every row and dollar is accounted for, and publishes a governed star schema with lineage.

The data is the 2017 Home Mortgage Disclosure Act (HMDA) Loan/Application Register for New Jersey: **349,563 mortgage applications, 78 fields, 856 lenders**. Every U.S. mortgage lender above a size threshold must file one record per application each year, and the regulator checks each filing against numbered edit rules before accepting it. That makes it a good real-world stand-in for any "regulated submission" workflow.

## Results on the full file

| | |
|---|---|
| Rows received | 349,563 |
| Passed every check | 329,561 |
| Published with a quality flag | 19,848 |
| Quarantined (held back, with reasons) | 154 |
| Checks run | 103: 102 on every row (92 error-level, 10 quality-level) and 1 on each lender |
| Official 2017 edits implemented | 23 (20 validity edits, plus quality edits Q039, Q066 and Q074) |
| Lender-level check (Q074) | 20 lenders in scope, 3 flagged |
| Reconciliation checks | 9 of 9 passed (rows, rows by action, loan dollars, lenders, keys, gold totals) |
| Tests | 33 passing (rule mutations, end-to-end, re-runs, tampered file, schema drift, circuit breaker, dbt build) |
| Run time | about 10 seconds on a 2-core machine |

![Row outcomes](outputs/charts/1_row_outcomes.png)

## How it works

```mermaid
flowchart LR
    A[Source zip<br/>SHA-256 + row count] --> B[Schema check<br/>78 columns]
    B --> C[(Bronze<br/>as received)]
    C --> D[102 row checks<br/>+ 1 lender check]
    D --> E[(Silver<br/>typed, standardized)]
    D --> F[(Quarantine<br/>with reasons)]
    E --> G{Error rate<br/>under limit?}
    G -->|no| X[Stop: nothing published]
    G -->|yes| H[Reconcile<br/>control totals]
    H --> I[(Gold<br/>star schema + marts)]
    I --> J[Governance<br/>classify, role views, suppress]
    J --> K[Analysis]
    K --> L[Lineage events<br/>+ run manifest]
```

| Step | What happens | Code |
|---|---|---|
| 1. Verify | Downloads the zip if missing, checks the file's SHA-256 and row count against config. A changed byte stops the run before anything is loaded. | `ingest.py` |
| 2. Schema check | Compares the header with the 2017 record layout. A renamed or missing column stops the run. | `schema_check.py` |
| 3. Bronze | Lands the file unchanged (all text) in a Delta table, with source file, checksum, run id and load time on every row. Re-running the same file is skipped, so nothing is loaded twice. | `ingest.py` |
| 4. Edit checks | 102 row checks and 1 lender-level check, all defined in YAML, not code. Code-list and field-length checks are generated from the schema. Each check cites its source. | `edits.py`, `config/edits.yaml` |
| 5. Silver / quarantine | Rows that fail an error-level check go to quarantine with the failed rule ids. Nothing is deleted. Quality-level failures are published with a flag. | `silver.py` |
| 6. Circuit breaker | If the error rate is above the configured limit, the run stops and gold is not published. | `silver.py` |
| 7. Reconcile | Bronze rows = silver + quarantine, rows by action type, total loan dollars, lender count, unique keys, then gold totals = silver. Any mismatch stops the run. | `reconcile.py` |
| 8. Gold | Star schema (`fact_lar`, `dim_lender`, `dim_geography`, `dim_code`) and marts for market, lender, county, denial-by-group and data-quality follow-up. Written as Delta tables, loaded into a DuckDB warehouse and exported to CSV. | `gold.py`, `sql/gold.sql` |
| 9. Governance | Every column is classified (public, quasi-identifier, sensitive demographic, confidential financial). Role-based views expose only what each role needs. Rates on fewer than 10 records are suppressed. The data dictionary and access policy are generated from config, so they cannot drift from the code. | `governance.py` |
| 10. Analysis | Compares the file's data quality with a published research paper and runs a fair-lending screen (below). | `analysis.py` |
| 11. Lineage | OpenLineage-style events with column-level lineage, a run manifest with config checksums and task timings, and run history. Every Delta commit carries the run id. | `lineage.py` |

Tables use the Delta Lake format, the same open table format used by Microsoft Fabric lakehouses and Databricks.

## The checks

Rule ids starting with **V** or **Q** are the official edit numbers from the CFPB's 2017 Filing Instructions Guide. For example:

| Id | Rule | Rows failed |
|---|---|---|
| V347 | If type of purchaser = 1-9, action taken must be 1 or 6 (only originated or purchased loans can be sold) | 0 |
| V505 | If action taken = 2-8, rate spread must be NA | 0 |
| V565 | If action taken = 6 (purchased), lien status must be 4 | 0 |
| V570 | First-lien rate spread must be NA or 1.50 to 99.99 | 0 |
| Q039 | High-cost (HOEPA) originated loan should have a rate spread | 22 |
| Q074 | A lender with 250+ FHA/VA refinances should sell more than 20% of them | 3 lenders |

The file passes every official validity edit, which is expected for data the regulator already accepted. The pipeline's own checks (C, W, F, N) are where the real issues show up:

![Checks that fired](outputs/charts/2_checks_fired.png)

- **154 rows have no loan amount** (C01). All 154 came from one credit union filer, and they were every row that filer sent. That points to something in one submission rather than random noise, so the first step is a single follow-up with that filer. The rows are quarantined with the reason, not dropped.
- **1,586 rows are exact copies of another row** (W08). They are flagged rather than removed, because the public file withholds the sequence number that would prove they are true duplicates.
- **16,290 applications from people have no income** (W03). This is allowed when the lender did not rely on income, so it is a flag for follow-up, not an error.
- **72 incomes and 8 loan amounts are wider than the record format allows** (W02, W01). Every one of the 8 loan amounts is a multifamily loan.

Every check is tested by taking a real row that passes everything, breaking one field, and confirming the right check catches it (`tests/test_rules.py`).

## Research basis

The checks and findings follow **Avery, Brevoort and Canner (2007), "Opportunities and Issues in Using HMDA Data"**, Journal of Real Estate Research 29(4), which lists the known problems in HMDA data. Comparing this file with the national numbers in the paper:

| Measure | Paper (national, 2005) | This file (NJ, 2017) |
|---|---|---|
| Income missing, first-lien home purchase applications | 5.6% | 3.1% (of 143,805) |
| Race or ethnicity missing (applications from people) | 16% | 16.1% (of 289,818) |
| Only one of race or ethnicity given | 5.6% | 4.5% |
| High-cost (HOEPA) lending concentrated in few lenders | 10 institutions made about 70% | 7 lenders; the top one made 35% of 26 loans |

Two more findings the paper's issues predict:

- **Denial reasons are uneven by regulator.** 100% of denials from OCC-supervised banks (agency code 1) have a reason, against 54% for FDIC-supervised banks and 61% for lenders that report to HUD. Before 2018, Regulation C made denial reasons optional (official edit V385 requires them only from agency code 1), so this is a completeness finding, not an error.
- **The purchaser field only exists for loans that were made**, so it cannot be used to study denials (check V347).

### Fair-lending screen

Using the standard screening sample (conventional, home purchase, first lien, owner-occupied, 1-4 family, credit decisions; 59,719 applications at 531 lenders), denial rates by group were measured three ways: the raw gap, with the controls HMDA provides (income, loan size, sex, co-applicant, tract characteristics), and comparing applicants at the same lender (lender fixed effects). Standard errors are clustered by lender.

![Denial gaps](outputs/charts/3_denial_gaps.png)

| Gap vs non-Hispanic White applicants (percentage points) | Raw | With HMDA controls | Same lender |
|---|---|---|---|
| Non-Hispanic Black | 12.8 | 10.4 | 8.7 |
| Hispanic (any race) | 7.5 | 5.2 | 4.3 |
| Non-Hispanic Asian | 2.7 | 1.6 | 1.0 (not significant) |

The gaps shrink as controls are added, which is the paper's point: the lender and the borrower's profile explain part of the raw difference. **These are screening numbers, not findings of discrimination.** The 2017 public file has no credit score, debt-to-income or loan-to-value, so HMDA alone cannot show whether a lender broke fair-lending law.

## Running it

```bash
pip install -r requirements.txt
PYTHONPATH=src python -m mortgage_pipeline run            # downloads the 12 MB zip if needed
PYTHONPATH=src python -m mortgage_pipeline status         # last run summary
PYTHONPATH=src python -m mortgage_pipeline history silver/hmda_lar   # table versions and the runs that wrote them
python -m pytest                                           # 33 tests on a 2,811-row real sample
```

`--force` reloads a file that was already ingested. Everything a run needs is in `config/`: the source, checksum, thresholds, privacy settings and every check. See `docs/runbook.md` for scheduling, failures and recovery.

## dbt models

The core of the gold layer is also built as a dbt project in `dbt/`, on top of the silver table in the DuckDB warehouse.

| Model | Type | What it is |
|---|---|---|
| `stg_applications` | view | The 27 silver columns the marts need, with dollar fields cast to numbers |
| `dim_lender` | table | One row per lender (respondent id and supervising agency) |
| `dim_geography` | table | One row per census tract |
| `fct_applications` | table | One row per application, with decision, denial, origination, sale and quality flags |
| `mart_lender_summary` | table | Lender scorecard; rates on fewer than 10 records are suppressed |

The build runs 22 data tests: unique and not-null keys, accepted values for the action taken and quality status, relationships from the fact table to both dimensions, and three SQL tests (fact rows match staged rows, loan dollars match the staged total, no published rate is based on fewer than 10 records).

```bash
dbt build --project-dir dbt --profiles-dir dbt      # after a pipeline run; reads lakehouse/warehouse.duckdb
MORTGAGE_WAREHOUSE=/path/to/warehouse.duckdb dbt build --project-dir dbt --profiles-dir dbt
```

`tests/test_dbt.py` runs the build on the test warehouse and confirms that a duplicated application fails it. The models avoid DuckDB-only syntax so another warehouse could be added as a target; only DuckDB has been tested.

## Outputs

| Path | What it is |
|---|---|
| `lakehouse/` | Delta tables: bronze, silver, quarantine, gold, `_dq` (check results, row failures, lender check, reconciliation), `_ops` (ingest log, run history, manifests) |
| `lakehouse/warehouse.duckdb` | Gold tables and role-based views for SQL access |
| `outputs/marts/*.csv` | Gold marts for reporting tools such as Power BI |
| `outputs/run_manifest.json` | What ran, with which config, how long each task took, and every count |
| `outputs/rule_results.csv` | Every check with rows checked, rows failed and source |
| `outputs/analysis_results.json` | Paper comparison and fair-lending screen |
| `docs/data_dictionary.md`, `docs/access_policy.md` | Generated by the pipeline from config |
| `docs/lineage_events.json` | Lineage events, including which source fields feed each silver column |
| `logs/<run_id>.jsonl` | Structured log of every event |

## Project layout

```
config/      pipeline.yaml (source, thresholds), schema.yaml (78-column layout, code lists, classifications), edits.yaml (all checks)
sql/         gold.sql (star schema and marts)
dbt/         dbt project: staging and mart models, schema tests, SQL tests (assert_*.sql)
src/mortgage_pipeline/
             ingest, schema_check, edits, silver, reconcile, gold, governance, analysis, lineage, orchestrate, __main__
tests/       test_rules.py, test_pipeline.py, test_dbt.py, fixtures/ (2,811 real rows, and the script that built them)
docs/        runbook, data dictionary, access policy, lineage, test results, source documents (record format, code sheet)
.github/workflows/ci.yml   runs the tests on every push
```

## Limitations

- The public file withholds the application date, sequence number and edit status, so edits that rely on them cannot be run, and true duplicates cannot be proven.
- Q074 is run on the public file, which approximates the lender-level check the regulator runs on the full submission.
- One state and one year. The design does not depend on either: a new file only needs its checksum and row count in config.
- The fair-lending numbers are a screen. They are not evidence of discrimination by any lender.

## Sources

- Consumer Financial Protection Bureau, HMDA historic data 2007-2017 (2017, New Jersey, all records, with labels): https://www.consumerfinance.gov/data-research/hmda/historic-data/
- CFPB, Filing Instructions Guide for HMDA Data Collected in 2017 (August 2017), section 1.3 Edit Specifications: https://files.ffiec.cfpb.gov/documentation/2017-hmda-fig.pdf
- FFIEC, 2017 LAR record format and code sheet (copies in `docs/source/`)
- Avery, R. B., Brevoort, K. P., and Canner, G. B. (2007). Opportunities and Issues in Using HMDA Data. Journal of Real Estate Research, 29(4), 351-380. https://doi.org/10.1080/10835547.2007.12091206
- Regulation C before the 2015 rule took effect allowed optional reporting of denial reasons: Federal Register, 83 FR 45325 (September 7, 2018)
