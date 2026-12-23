# Lineage

```
legacy.Txn ----> stg.txn ----> t_ranked (dedupe) ----> t_good ----> dw.fact_txn ----> reports / reconciliation
legacy.Account --------------> dw.dim_account  ------^
legacy.Customer + Segment_Hist -> dw.dim_customer (SCD2) ^
legacy.Product ---------------> dw.dim_product
```

| Column in fact_txn | Source | Rule |
|---|---|---|
| txn_id | Txn.txn_id | latest copy wins |
| date_key | Txn.txn_date | yyyymmdd of business date |
| customer_key | Segment_Hist via Account.cust_id | as-of join on txn_date |
| signed_amount | Txn.amount, Txn.txn_type | C = +, D = - |
| is_late_arriving | Txn.src_updated_at vs txn_date | date(posted) > txn_date |

Quality rules are enforced in `src/dq.py` (gate after each load) and
`src/reconcile.py` (legacy vs warehouse).
