-- Amazon Redshift version of the warehouse tables.
-- STATUS: written for Redshift, NOT run on a real cluster (no AWS account used).
-- The tested implementation is sql/ddl.sql on DuckDB (PostgreSQL-like dialect).

CREATE TABLE dw.dim_date (
    date_key INTEGER NOT NULL, full_date DATE, year SMALLINT, month SMALLINT,
    day SMALLINT, day_of_week SMALLINT, is_weekend BOOLEAN,
    PRIMARY KEY (date_key)
) DISTSTYLE ALL SORTKEY (date_key);

CREATE TABLE dw.dim_customer (
    customer_key BIGINT NOT NULL, cust_id INTEGER, cust_name VARCHAR(100), branch VARCHAR(30),
    segment VARCHAR(12), valid_from DATE, valid_to DATE, is_current BOOLEAN,
    PRIMARY KEY (customer_key)
) DISTSTYLE ALL SORTKEY (cust_id, valid_from);

CREATE TABLE dw.dim_account (
    account_key BIGINT NOT NULL, acct_id BIGINT, cust_id INTEGER, product_key INTEGER,
    open_date DATE, status VARCHAR(10), PRIMARY KEY (account_key)
) DISTSTYLE ALL;

-- Fact: distribute on account_key (joins and per-account balances), sort on date_key
-- (most reports filter by date range). Choices are a starting point; they would be
-- tuned against real query patterns using system tables (SVL_QUERY_REPORT, etc).
CREATE TABLE dw.fact_txn (
    txn_id BIGINT NOT NULL, date_key INTEGER, account_key BIGINT, customer_key BIGINT,
    product_key INTEGER, amount DECIMAL(18,2), signed_amount DECIMAL(18,2),
    txn_type CHAR(1), channel VARCHAR(10), src_updated_at TIMESTAMP,
    batch_id VARCHAR(20), is_late_arriving BOOLEAN,
    PRIMARY KEY (txn_id)   -- informational in Redshift: NOT enforced
) DISTKEY (account_key) SORTKEY (date_key);

-- Idempotent incremental load pattern (Redshift does not enforce keys):
--   BEGIN;
--   DELETE FROM dw.fact_txn USING stg.txn_good g WHERE dw.fact_txn.txn_id = g.txn_id;
--   INSERT INTO dw.fact_txn SELECT * FROM stg.txn_good;
--   COMMIT;
-- Staging data would arrive via COPY from S3 (Glue job output), not shown here.
