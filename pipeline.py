"""Batch pipeline: legacy banking source (SQLite) -> star-schema warehouse (DuckDB).

Design points (each one is covered by a test):
  * incremental load by watermark on src_updated_at
  * late-arriving facts land on their real txn_date, not the load date
  * idempotent: facts are loaded with delete-then-insert on txn_id, so a rerun
    of any batch gives the same result (safe reruns)
  * SCD Type 2 customer dimension (segment changes keep history)
  * bad rows are never silently dropped: duplicates, orphans and invalid rows
    go to audit.rejects with a reason
  * the whole batch runs in one transaction; a failed data-quality gate
    rolls it back
"""
import sqlite3
from datetime import date, datetime, timedelta
from pathlib import Path

import duckdb
import pandas as pd

import dq

ROOT = Path(__file__).resolve().parent.parent
PIPELINE = "txn_daily"
FAR_FUTURE = date(9999, 12, 31)


def connect(wh_path: str):
    con = duckdb.connect(wh_path)
    con.execute((ROOT / "sql" / "ddl.sql").read_text())
    return con


# ---------------------------------------------------------------- dimensions
def load_dim_date(con, start: date, end: date):
    days = pd.date_range(start, end, freq="D")
    df = pd.DataFrame({
        "date_key": [int(d.strftime("%Y%m%d")) for d in days],
        "full_date": [d.date() for d in days],
        "year": days.year, "month": days.month, "day": days.day,
        "day_of_week": days.dayofweek + 1,
        "is_weekend": days.dayofweek >= 5,
    })
    con.register("v_date", df)
    con.execute("DELETE FROM dw.dim_date WHERE date_key IN (SELECT date_key FROM v_date)")
    con.execute("INSERT INTO dw.dim_date SELECT * FROM v_date")
    con.unregister("v_date")


def load_dim_product(con, legacy):
    df = pd.read_sql("SELECT product_code, product_name, segment FROM Product ORDER BY product_code", legacy)
    df.insert(0, "product_key", range(1, len(df) + 1))
    con.register("v", df)
    con.execute("DELETE FROM dw.dim_product")
    con.execute("INSERT INTO dw.dim_product SELECT * FROM v")
    con.unregister("v")


def load_dim_customer_scd2(con, legacy):
    """Rebuild SCD2 deterministically from the legacy segment history.

    Surrogate key = cust_id * 100 + version, so keys stay stable across reruns.
    """
    hist = pd.read_sql(
        """SELECT h.cust_id, c.cust_name, c.branch, h.segment, h.effective_date
           FROM Customer_Segment_Hist h JOIN Customer c USING (cust_id)
           ORDER BY h.cust_id, h.effective_date""", legacy)
    hist["effective_date"] = pd.to_datetime(hist["effective_date"]).dt.date
    rows = []
    for cust_id, g in hist.groupby("cust_id"):
        g = g.reset_index(drop=True)
        for i, r in g.iterrows():
            last = i == len(g) - 1
            valid_to = FAR_FUTURE if last else g.loc[i + 1, "effective_date"] - timedelta(days=1)
            rows.append((int(cust_id) * 100 + i + 1, int(cust_id), r.cust_name, r.branch,
                         r.segment, r.effective_date, valid_to, last))
    df = pd.DataFrame(rows, columns=["customer_key", "cust_id", "cust_name", "branch",
                                     "segment", "valid_from", "valid_to", "is_current"])
    con.register("v", df)
    con.execute("DELETE FROM dw.dim_customer")
    con.execute("INSERT INTO dw.dim_customer SELECT * FROM v")
    con.unregister("v")


def load_dim_account(con, legacy):
    df = pd.read_sql(
        "SELECT acct_id, cust_id, product_code, open_date, status FROM Account", legacy)
    prod = con.execute("SELECT product_code, product_key FROM dw.dim_product").df()
    df = df.merge(prod, on="product_code", how="left")
    out = pd.DataFrame({
        "account_key": df.acct_id, "acct_id": df.acct_id, "cust_id": df.cust_id,
        "product_key": df.product_key,
        "open_date": pd.to_datetime(df.open_date).dt.date, "status": df.status})
    con.register("v", out)
    con.execute("DELETE FROM dw.dim_account")
    con.execute("INSERT INTO dw.dim_account SELECT * FROM v")
    con.unregister("v")


# ------------------------------------------------------------------ batch run
def _watermark(con):
    r = con.execute("SELECT last_src_updated_at FROM audit.watermark WHERE pipeline = ?",
                    [PIPELINE]).fetchone()
    return r[0] if r else datetime(1900, 1, 1)


def run_batch(wh_path: str, legacy_path: str, load_date: date, rerun: bool = False) -> dict:
    """Load all legacy rows posted up to the end of `load_date`.

    rerun=True re-processes the batch window recorded in audit.load_log
    for this load_date (same rows, same result - idempotent).
    """
    batch_id = load_date.isoformat()
    cutoff = datetime(load_date.year, load_date.month, load_date.day) + timedelta(days=1)
    con = connect(wh_path)
    if not rerun:
        # a second incremental run for the same date gets its own batch id, so it
        # can never overwrite the staging rows / reject log of the first run
        n = con.execute("SELECT COUNT(*) FROM audit.load_log WHERE status='SUCCESS' "
                        "AND (batch_id = ? OR batch_id LIKE ?)", [batch_id, batch_id + "#%"]).fetchone()[0]
        if n:
            batch_id = f"{batch_id}#{n}"
    legacy = sqlite3.connect(legacy_path)
    started = datetime.now()

    if rerun:
        prev = con.execute(
            "SELECT watermark_from, watermark_to FROM audit.load_log "
            "WHERE batch_id = ? AND status = 'SUCCESS' ORDER BY finished_at DESC LIMIT 1",
            [batch_id]).fetchone()
        if not prev:
            raise ValueError(f"cannot rerun batch {batch_id}: no successful run recorded")
        wm_from, cutoff = prev
    else:
        wm_from = _watermark(con)

    stats = dict(batch_id=batch_id, status="FAILED", rows_extracted=0, rows_duplicate=0,
                 rows_rejected=0, rows_loaded=0, rows_late_arriving=0, message="")
    con.execute("BEGIN TRANSACTION")
    try:
        # dimensions first so facts can resolve keys
        load_dim_date(con, date(2025, 1, 1), date(2026, 12, 31))
        load_dim_product(con, legacy)
        load_dim_customer_scd2(con, legacy)
        load_dim_account(con, legacy)

        # 1) extract the increment into staging
        raw = pd.read_sql(
            "SELECT txn_id, acct_id, txn_date, amount, txn_type, channel, src_updated_at "
            "FROM Txn WHERE src_updated_at > ? AND src_updated_at <= ?",
            legacy, params=[wm_from.isoformat(sep=" "), cutoff.isoformat(sep=" ")])
        raw["txn_date"] = pd.to_datetime(raw["txn_date"]).dt.date
        raw["src_updated_at"] = pd.to_datetime(raw["src_updated_at"])
        raw.insert(0, "batch_id", batch_id)
        con.execute("DELETE FROM stg.txn WHERE batch_id = ?", [batch_id])
        con.execute("DELETE FROM audit.rejects WHERE batch_id = ?", [batch_id])
        con.register("v_raw", raw)
        con.execute("INSERT INTO stg.txn SELECT * FROM v_raw")
        con.unregister("v_raw")
        stats["rows_extracted"] = len(raw)

        # 2) duplicates: keep the latest copy of each txn_id, log the rest
        con.execute("""
            CREATE OR REPLACE TEMP TABLE t_ranked AS
            SELECT *, ROW_NUMBER() OVER (PARTITION BY txn_id ORDER BY src_updated_at DESC) AS rn
            FROM stg.txn WHERE batch_id = ?""", [batch_id])
        con.execute("""
            INSERT INTO audit.rejects
            SELECT batch_id, txn_id, 'DUPLICATE', 'extra copy of txn_id within batch'
            FROM t_ranked WHERE rn > 1""")
        stats["rows_duplicate"] = con.execute(
            "SELECT COUNT(*) FROM t_ranked WHERE rn > 1").fetchone()[0]

        # 3) validation: orphan accounts and invalid values are rejected, never guessed
        con.execute("""
            INSERT INTO audit.rejects
            SELECT r.batch_id, r.txn_id, 'ORPHAN_ACCOUNT', 'acct_id ' || r.acct_id || ' not in dim_account'
            FROM t_ranked r LEFT JOIN dw.dim_account a ON r.acct_id = a.acct_id
            WHERE r.rn = 1 AND a.acct_id IS NULL""")
        con.execute("""
            INSERT INTO audit.rejects
            SELECT batch_id, txn_id, 'INVALID_VALUE', 'amount<=0 or bad txn_type'
            FROM t_ranked WHERE rn = 1 AND (amount IS NULL OR amount <= 0 OR txn_type NOT IN ('C','D'))""")
        stats["rows_rejected"] = con.execute(
            "SELECT COUNT(*) FROM audit.rejects WHERE batch_id = ? AND reason <> 'DUPLICATE'",
            [batch_id]).fetchone()[0]

        # 4) good rows, with as-of (SCD2) customer lookup on txn_date
        con.execute("""
            CREATE OR REPLACE TEMP TABLE t_good AS
            SELECT r.txn_id,
                   CAST(strftime(r.txn_date, '%Y%m%d') AS INTEGER) AS date_key,
                   a.account_key, c.customer_key, a.product_key,
                   r.amount,
                   CASE WHEN r.txn_type = 'C' THEN r.amount ELSE -r.amount END AS signed_amount,
                   r.txn_type, r.channel, r.src_updated_at, r.batch_id,
                   CAST(r.src_updated_at AS DATE) > r.txn_date AS is_late_arriving
            FROM t_ranked r
            JOIN dw.dim_account a ON r.acct_id = a.acct_id
            JOIN dw.dim_customer c ON c.cust_id = a.cust_id
                 AND r.txn_date BETWEEN c.valid_from AND c.valid_to
            WHERE r.rn = 1 AND r.amount > 0 AND r.txn_type IN ('C','D')""")

        # 5) idempotent load: delete-then-insert on the business key
        con.execute("DELETE FROM dw.fact_txn WHERE txn_id IN (SELECT txn_id FROM t_good)")
        con.execute("INSERT INTO dw.fact_txn SELECT * FROM t_good")
        stats["rows_loaded"] = con.execute("SELECT COUNT(*) FROM t_good").fetchone()[0]
        stats["rows_late_arriving"] = con.execute(
            "SELECT COUNT(*) FROM t_good WHERE is_late_arriving").fetchone()[0]

        # rows must be accounted for: extracted = loaded + duplicates + rejected
        if stats["rows_extracted"] != stats["rows_loaded"] + stats["rows_duplicate"] + stats["rows_rejected"]:
            raise RuntimeError("row accounting mismatch: " + str(stats))

        # 6) data-quality gate
        results = dq.run_checks(con)
        failed = dq.critical_failures(results)
        if failed:
            raise RuntimeError(f"data-quality gate failed: {failed}")

        # 7) advance watermark (not on rerun)
        if not rerun:
            new_wm = raw["src_updated_at"].max().to_pydatetime() if len(raw) else wm_from
            con.execute(
                "INSERT OR REPLACE INTO audit.watermark VALUES (?, ?)", [PIPELINE, new_wm])
        con.execute("COMMIT")
        stats["status"] = "SUCCESS"
    except Exception as e:  # roll the whole batch back
        con.execute("ROLLBACK")
        stats["message"] = str(e)[:500]
    finally:
        con.execute(
            "INSERT INTO audit.load_log VALUES (?,?,?,?,?,?,?,?,?,?,?,?)",
            [batch_id, stats["status"], started, datetime.now(), wm_from, cutoff,
             stats["rows_extracted"], stats["rows_duplicate"], stats["rows_rejected"],
             stats["rows_loaded"], stats["rows_late_arriving"], stats["message"]])
        con.close()
        legacy.close()
    return stats


def run_all(wh_path: str, legacy_path: str, start: date, days: int) -> list:
    return [run_batch(wh_path, legacy_path, start + timedelta(days=i)) for i in range(days)]
