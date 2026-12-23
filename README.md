# Banking Data Warehouse: Legacy Migration, Star Schema and Reconciliation

A data-engineering project that migrates a **synthetic** legacy banking system
into a star-schema warehouse and proves the result is correct. Built to practise
the work behind a bank reporting platform: incremental loads, late-arriving data,
safe reruns, reconciliation and automated data quality.

> All data is synthetic (seeded, reproducible). It is not real bank data and
> not from any employer or client.

## What it does

```
legacy SQLite (stand-in for SQL Server)        warehouse (DuckDB, PostgreSQL-like)
 Customer, Segment history, Account, Txn  -->  stg -> dw (dim_date, dim_product,
 (duplicates, orphans, late postings)            dim_customer SCD2, dim_account, fact_txn)
                                                 audit (load_log, rejects, watermark)
```

| Capability | How it is done | Verified by |
|---|---|---|
| Incremental load | watermark on `src_updated_at` | `test_normal_rerun_without_new_data_loads_nothing` |
| Late-arriving data | facts land on real `txn_date`, flagged `is_late_arriving` | `test_late_arriving_facts_land_on_their_real_txn_date` |
| Safe reruns (idempotent) | delete-then-insert on `txn_id`; rerun of a batch gives identical checksum | `test_rerun_of_a_batch_is_idempotent` |
| SCD Type 2 | customer segment history (Retail to SME) with as-of join | `test_scd2_keeps_segment_history` |
| Bad data never silently dropped | duplicates, orphan accounts, invalid rows go to `audit.rejects` with a reason | `test_duplicates_and_orphans_are_caught_and_logged` |
| Row accounting | extracted = loaded + duplicates + rejected, every batch | `test_every_extracted_row_is_accounted_for` |
| Automated data quality gate | 11 SQL checks after each load; critical failure rolls the batch back | `test_quality_gate_rolls_back_a_bad_batch` |
| Reconciliation | independent legacy-side calculation vs warehouse (counts, amounts, balances) | `test_reconciliation_ties_out`, `..._detects_a_tampered_amount` |

## Real results (30 daily batches, seed 42)

- 5,221 legacy rows: 5,198 loaded, 15 duplicates removed, 8 orphan-account rows rejected, **0 unexplained**
- 58 late-arriving transactions loaded onto their correct business date
- 12 customers changed segment; 312 customer dimension rows (SCD2)
- Reconciliation: 88 day x segment cells and 449 account balances, **0 mismatches** (`docs/RECONCILIATION_REPORT.md`)
- 11 tests pass

## Run it

```bash
pip install -r requirements.txt
python src/run_all.py          # builds synthetic legacy data + runs 30 batches
python src/reconcile.py        # writes docs/RECONCILIATION_REPORT.md
pytest -q tests
```

## Honest status

| Item | Status |
|---|---|
| Python pipeline, SQL, tests, reconciliation | **Run and tested** (DuckDB + SQLite) |
| `redshift/ddl_redshift.sql` (DISTKEY / SORTKEY design) | Written, **not run on Amazon Redshift** |
| `legacy/sp_daily_account_balance.sql` (T-SQL stored procedure) | Representative example written for this project, **not run on SQL Server** |
| Redshift performance tuning | **Not done**; no cluster used, distribution/sort keys are a design starting point |
| Glue / Airflow scheduling | Not included here (see the separate Airflow ETL project) |

DuckDB is used as a local stand-in because its SQL dialect is close to
Redshift's (PostgreSQL-based). Porting notes are in `docs/MIGRATION_NOTES.md`.

## Docs

- `docs/MIGRATION_NOTES.md`: legacy T-SQL logic mapped to warehouse SQL and how parity was checked
- `docs/DATA_DICTIONARY.md`: tables and columns
- `docs/LINEAGE.md`: source-to-report lineage and where each rule is enforced
- `docs/RECONCILIATION_REPORT.md`: output of the latest reconciliation run
