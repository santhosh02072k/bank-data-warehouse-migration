-- Warehouse DDL (DuckDB dialect, PostgreSQL-like, close to Amazon Redshift).
-- See redshift/ddl_redshift.sql for the Redshift-flavoured version (not run).
CREATE SCHEMA IF NOT EXISTS stg;
CREATE SCHEMA IF NOT EXISTS dw;
CREATE SCHEMA IF NOT EXISTS audit;

CREATE TABLE IF NOT EXISTS stg.txn (
    batch_id VARCHAR, txn_id BIGINT, acct_id BIGINT, txn_date DATE,
    amount DOUBLE, txn_type VARCHAR, channel VARCHAR, src_updated_at TIMESTAMP
);

CREATE TABLE IF NOT EXISTS dw.dim_date (
    date_key INTEGER PRIMARY KEY, full_date DATE, year INTEGER, month INTEGER,
    day INTEGER, day_of_week INTEGER, is_weekend BOOLEAN
);
CREATE TABLE IF NOT EXISTS dw.dim_product (
    product_key INTEGER PRIMARY KEY, product_code VARCHAR, product_name VARCHAR, segment VARCHAR
);
-- SCD Type 2 on segment: one row per customer per segment period.
CREATE TABLE IF NOT EXISTS dw.dim_customer (
    customer_key BIGINT PRIMARY KEY, cust_id INTEGER, cust_name VARCHAR, branch VARCHAR,
    segment VARCHAR, valid_from DATE, valid_to DATE, is_current BOOLEAN
);
CREATE TABLE IF NOT EXISTS dw.dim_account (
    account_key BIGINT PRIMARY KEY, acct_id BIGINT, cust_id INTEGER,
    product_key INTEGER, open_date DATE, status VARCHAR
);
CREATE TABLE IF NOT EXISTS dw.fact_txn (
    txn_id BIGINT PRIMARY KEY, date_key INTEGER, account_key BIGINT, customer_key BIGINT,
    product_key INTEGER, amount DOUBLE, signed_amount DOUBLE, txn_type VARCHAR,
    channel VARCHAR, src_updated_at TIMESTAMP, batch_id VARCHAR, is_late_arriving BOOLEAN
);

CREATE TABLE IF NOT EXISTS audit.load_log (
    batch_id VARCHAR, status VARCHAR, started_at TIMESTAMP, finished_at TIMESTAMP,
    watermark_from TIMESTAMP, watermark_to TIMESTAMP,
    rows_extracted INTEGER, rows_duplicate INTEGER, rows_rejected INTEGER,
    rows_loaded INTEGER, rows_late_arriving INTEGER, message VARCHAR
);
CREATE TABLE IF NOT EXISTS audit.rejects (
    batch_id VARCHAR, txn_id BIGINT, reason VARCHAR, detail VARCHAR
);
CREATE TABLE IF NOT EXISTS audit.watermark (
    pipeline VARCHAR PRIMARY KEY, last_src_updated_at TIMESTAMP
);
