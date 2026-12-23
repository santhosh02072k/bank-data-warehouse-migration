"""Automated data-quality checks, run as a gate after every batch load.

Each check is a SQL query that returns the number of violating rows.
severity='critical' checks abort (roll back) the batch; 'warn' checks are
logged only.
"""
from dataclasses import dataclass


@dataclass
class Check:
    name: str
    severity: str
    sql: str


CHECKS = [
    Check("fact_txn_id_unique", "critical",
          "SELECT COUNT(*) - COUNT(DISTINCT txn_id) FROM dw.fact_txn"),
    Check("fact_keys_not_null", "critical",
          """SELECT COUNT(*) FROM dw.fact_txn WHERE txn_id IS NULL OR date_key IS NULL
             OR account_key IS NULL OR customer_key IS NULL OR product_key IS NULL"""),
    Check("fact_amount_positive", "critical",
          "SELECT COUNT(*) FROM dw.fact_txn WHERE amount <= 0"),
    Check("fact_type_valid", "critical",
          "SELECT COUNT(*) FROM dw.fact_txn WHERE txn_type NOT IN ('C','D')"),
    Check("signed_amount_consistent", "critical",
          """SELECT COUNT(*) FROM dw.fact_txn WHERE
             (txn_type='C' AND signed_amount <> amount) OR (txn_type='D' AND signed_amount <> -amount)"""),
    Check("fk_account_exists", "critical",
          """SELECT COUNT(*) FROM dw.fact_txn f LEFT JOIN dw.dim_account a
             ON f.account_key = a.account_key WHERE a.account_key IS NULL"""),
    Check("fk_customer_exists", "critical",
          """SELECT COUNT(*) FROM dw.fact_txn f LEFT JOIN dw.dim_customer c
             ON f.customer_key = c.customer_key WHERE c.customer_key IS NULL"""),
    Check("fk_date_exists", "critical",
          """SELECT COUNT(*) FROM dw.fact_txn f LEFT JOIN dw.dim_date d
             ON f.date_key = d.date_key WHERE d.date_key IS NULL"""),
    Check("scd2_one_current_row_per_customer", "critical",
          """SELECT COUNT(*) FROM (SELECT cust_id FROM dw.dim_customer WHERE is_current
             GROUP BY cust_id HAVING COUNT(*) <> 1)"""),
    Check("scd2_no_overlapping_periods", "critical",
          """SELECT COUNT(*) FROM dw.dim_customer a JOIN dw.dim_customer b
             ON a.cust_id = b.cust_id AND a.customer_key < b.customer_key
             AND a.valid_from <= b.valid_to AND b.valid_from <= a.valid_to"""),
    Check("txn_date_not_in_future", "warn",
          "SELECT COUNT(*) FROM dw.fact_txn f JOIN dw.dim_date d USING (date_key) WHERE d.full_date > CURRENT_DATE"),
]


def run_checks(con):
    """Return list of (name, severity, violations)."""
    return [(c.name, c.severity, con.execute(c.sql).fetchone()[0]) for c in CHECKS]


def critical_failures(results):
    return [(n, v) for n, sev, v in results if sev == "critical" and v > 0]
