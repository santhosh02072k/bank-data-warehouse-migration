# Data dictionary

## dw.fact_txn (grain: one row per transaction)
| Column | Meaning |
|---|---|
| txn_id | business key from legacy (unique) |
| date_key | yyyymmdd of the real transaction date (not the load date) |
| account_key / customer_key / product_key | surrogate keys; customer_key is the SCD2 row valid on txn_date |
| amount | positive transaction amount |
| signed_amount | credit = +amount, debit = -amount |
| txn_type | C credit, D debit |
| channel | BRANCH, ATM, ONLINE, MOBILE, WIRE |
| src_updated_at | when legacy posted the row (drives the watermark) |
| batch_id | pipeline batch that loaded the row |
| is_late_arriving | posted on a later day than txn_date |

## dimensions
- **dim_customer** (SCD2): customer_key = cust_id*100 + version; segment RETAIL/SME/CORPORATE; valid_from/valid_to; is_current
- **dim_account**: account_key = acct_id; product_key; open_date; status
- **dim_product**: product_code, product_name, segment
- **dim_date**: date_key, calendar attributes, is_weekend

## audit
- **load_log**: one row per batch (status, watermark window, row counts, message)
- **rejects**: every duplicate/orphan/invalid row with a reason
- **watermark**: last `src_updated_at` loaded
