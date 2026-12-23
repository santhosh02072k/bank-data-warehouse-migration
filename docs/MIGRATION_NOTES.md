# Migration notes: legacy T-SQL to warehouse SQL

Source logic: `legacy/sp_daily_account_balance.sql` (representative SQL Server stored
procedure, written for this project; not executed on SQL Server).

## Business rules preserved

| Legacy rule | Where it lives now |
|---|---|
| Latest copy of a duplicated `txn_id` wins (`ROW_NUMBER() ... rn = 1`) | `pipeline.py` step 2 (`t_ranked`), duplicates logged to `audit.rejects` |
| Credits add, debits subtract | `signed_amount` column in `fact_txn`; DQ check `signed_amount_consistent` |
| Only positive amounts, only types C/D | step 3 validation + DQ checks |
| Only transactions for existing accounts | orphans rejected with reason `ORPHAN_ACCOUNT` (legacy silently ignored them via the join) |
| Balance per account = sum of signed amounts | reconciliation level 3 |

## T-SQL to warehouse SQL (PostgreSQL / Redshift style)

| T-SQL | Warehouse SQL |
|---|---|
| `ISNULL(x, 0)` | `COALESCE(x, 0)` |
| `GETDATE()` | `CURRENT_TIMESTAMP` / `GETDATE()` (Redshift also supports it) |
| `;WITH d AS (...)` CTE | `WITH d AS (...)` |
| `SELECT TOP n` | `LIMIT n` |
| `SET NOCOUNT ON`, `CREATE PROCEDURE` | not needed; logic runs as a pipeline step |
| Row-by-row cursor loops | set-based `INSERT ... SELECT` |
| Unique key enforced by constraint | not enforced in Redshift: delete-then-insert on the key plus a DQ uniqueness check |

## How the migration was validated

1. **Row accounting:** legacy rows = loaded + duplicates + rejected (0 unexplained).
2. **Independent recomputation:** `reconcile.py` recomputes the "good" legacy rows with
   its own SQLite SQL (own dedupe, orphan rule and as-of segment lookup), then compares
   counts and amount totals by day and segment.
3. **Business-rule parity:** per-account balances (the stored-procedure rule) match to the cent.
4. **Negative test:** changing one amount by 10 in the warehouse makes reconciliation fail.

## Not covered

Performance tuning on a real cluster, real production volumes, cut-over planning.
