"""Reconcile the warehouse against the legacy source.

The legacy side is computed INDEPENDENTLY (plain SQLite SQL, own dedupe and
orphan rules, own as-of segment lookup) so the check is not just the pipeline
grading itself.

Three levels:
  1. Row accounting: legacy rows = loaded + duplicates + rejected
  2. Counts and amount totals by txn_date and segment (as of txn_date)
  3. Account balances: sum of signed amounts per account (business rule:
     credits add, debits subtract)

Anything that does not tie out is printed with the difference.
"""
import sqlite3
import sys
from pathlib import Path

import duckdb
import pandas as pd

LEGACY_GOOD_SQL = """
WITH dedup AS (
    SELECT txn_id, acct_id, txn_date, amount, txn_type,
           ROW_NUMBER() OVER (PARTITION BY txn_id ORDER BY src_updated_at DESC) rn
    FROM Txn
), good AS (
    SELECT d.* FROM dedup d JOIN Account a ON d.acct_id = a.acct_id
    WHERE d.rn = 1 AND d.amount > 0 AND d.txn_type IN ('C','D')
)
SELECT g.txn_id, g.acct_id, g.txn_date, g.amount, g.txn_type,
       CASE WHEN g.txn_type='C' THEN g.amount ELSE -g.amount END AS signed_amount,
       (SELECT h.segment FROM Customer_Segment_Hist h
         WHERE h.cust_id = a.cust_id AND h.effective_date <= g.txn_date
         ORDER BY h.effective_date DESC LIMIT 1) AS segment
FROM good g JOIN Account a ON g.acct_id = a.acct_id
"""


def reconcile(wh_path: str, legacy_path: str, tol: float = 0.005) -> dict:
    legacy = sqlite3.connect(legacy_path)
    wh = duckdb.connect(wh_path, read_only=True)
    out = {"issues": []}

    # 1) row accounting
    raw_rows = legacy.execute("SELECT COUNT(*) FROM Txn").fetchone()[0]
    loaded = wh.execute("SELECT COUNT(*) FROM dw.fact_txn").fetchone()[0]
    dups = wh.execute("SELECT COUNT(*) FROM audit.rejects WHERE reason='DUPLICATE'").fetchone()[0]
    rej = wh.execute("SELECT COUNT(*) FROM audit.rejects WHERE reason<>'DUPLICATE'").fetchone()[0]
    out["rows"] = dict(legacy_rows=raw_rows, loaded=loaded, duplicates=dups, rejected=rej,
                       unexplained=raw_rows - loaded - dups - rej)
    if out["rows"]["unexplained"] != 0:
        out["issues"].append(f"row accounting off by {out['rows']['unexplained']}")

    # 2) day x segment
    lg = pd.read_sql(LEGACY_GOOD_SQL, legacy)
    l_day = (lg.groupby(["txn_date", "segment"])
               .agg(legacy_count=("txn_id", "count"), legacy_amount=("amount", "sum"))
               .reset_index())
    w_day = wh.execute("""
        SELECT strftime(d.full_date, '%Y-%m-%d') AS txn_date, c.segment,
               COUNT(*) AS wh_count, SUM(f.amount) AS wh_amount
        FROM dw.fact_txn f JOIN dw.dim_date d USING (date_key)
        JOIN dw.dim_customer c ON f.customer_key = c.customer_key
        GROUP BY 1, 2""").df()
    m = l_day.merge(w_day, on=["txn_date", "segment"], how="outer").fillna(0)
    m["count_diff"] = m.legacy_count - m.wh_count
    m["amount_diff"] = (m.legacy_amount - m.wh_amount).round(2)
    bad = m[(m.count_diff != 0) | (m.amount_diff.abs() > tol)]
    out["day_segment_cells"] = len(m)
    out["day_segment_mismatches"] = len(bad)
    if len(bad):
        out["issues"].append(f"{len(bad)} day/segment cells do not tie out")
    out["day_segment_table"] = m

    # 3) account balances
    l_bal = lg.groupby("acct_id").signed_amount.sum().rename("legacy_balance")
    w_bal = wh.execute("""
        SELECT a.acct_id, SUM(f.signed_amount) AS wh_balance
        FROM dw.fact_txn f JOIN dw.dim_account a USING (account_key) GROUP BY 1""").df() \
        .set_index("acct_id").wh_balance
    b = pd.concat([l_bal, w_bal], axis=1).fillna(0)
    b["diff"] = (b.legacy_balance - b.wh_balance).round(2)
    out["accounts_checked"] = len(b)
    out["balance_mismatches"] = int((b["diff"].abs() > tol).sum())
    if out["balance_mismatches"]:
        out["issues"].append(f"{out['balance_mismatches']} account balances differ")

    out["ok"] = not out["issues"]
    legacy.close()
    wh.close()
    return out


def render(res: dict) -> str:
    r = res["rows"]
    lines = [
        "# Reconciliation report (legacy vs warehouse)", "",
        "| Check | Result |", "|---|---|",
        f"| Legacy rows | {r['legacy_rows']} |",
        f"| Loaded to fact_txn | {r['loaded']} |",
        f"| Duplicates removed (logged) | {r['duplicates']} |",
        f"| Rejected (logged) | {r['rejected']} |",
        f"| Unexplained rows | {r['unexplained']} |",
        f"| Day x segment cells compared | {res['day_segment_cells']} |",
        f"| Day x segment mismatches | {res['day_segment_mismatches']} |",
        f"| Accounts compared | {res['accounts_checked']} |",
        f"| Account balance mismatches | {res['balance_mismatches']} |",
        "", f"**Result: {'ALL TIE OUT' if res['ok'] else 'DISCREPANCIES: ' + '; '.join(res['issues'])}**",
    ]
    return "\n".join(lines)


if __name__ == "__main__":
    wh = sys.argv[1] if len(sys.argv) > 1 else "data/warehouse.duckdb"
    lg = sys.argv[2] if len(sys.argv) > 2 else "data/legacy.db"
    res = reconcile(wh, lg)
    text = render(res)
    Path("docs").mkdir(exist_ok=True)
    Path("docs/RECONCILIATION_REPORT.md").write_text(text + "\n")
    print(text)
    sys.exit(0 if res["ok"] else 1)
