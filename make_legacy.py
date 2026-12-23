"""Generate a SYNTHETIC 'legacy banking system' as a SQLite database.

Stand-in for the legacy SQL Server source. All data is made up (seeded, so it
is reproducible). Deliberate problems are injected so the pipeline has real
things to catch:

  * duplicate transaction rows (legacy has no unique constraint)
  * transactions pointing at accounts that do not exist (orphans)
  * late-arriving transactions (txn_date days before they were posted)
  * customers whose segment changes during the period (SCD Type 2 test)
"""
import random
import sqlite3
import sys
from datetime import date, datetime, timedelta
from pathlib import Path

SEED = 42
START = date(2026, 1, 1)
DAYS = 30
N_CUSTOMERS = 300

SEGMENTS = ["RETAIL", "SME", "CORPORATE"]
SEGMENT_WEIGHTS = [0.75, 0.2, 0.05]
PRODUCTS = {
    "CA01": ("Current Account", "RETAIL"),
    "SV01": ("Savings Account", "RETAIL"),
    "BC01": ("Business Current", "SME"),
    "BL01": ("Business Loan Account", "SME"),
    "CT01": ("Corporate Treasury", "CORPORATE"),
}
SEG_PRODUCTS = {
    "RETAIL": ["CA01", "SV01"],
    "SME": ["BC01", "BL01"],
    "CORPORATE": ["CT01"],
}
CHANNELS = ["BRANCH", "ATM", "ONLINE", "MOBILE", "WIRE"]
AMOUNT_RANGE = {"RETAIL": (5, 2500), "SME": (200, 40000), "CORPORATE": (5000, 400000)}

DDL = """
CREATE TABLE Customer (cust_id INTEGER, cust_name TEXT, branch TEXT, status TEXT);
CREATE TABLE Customer_Segment_Hist (cust_id INTEGER, segment TEXT, effective_date TEXT);
CREATE TABLE Product (product_code TEXT, product_name TEXT, segment TEXT);
CREATE TABLE Account (acct_id INTEGER, cust_id INTEGER, product_code TEXT,
                      open_date TEXT, status TEXT);
-- No primary key / unique constraint on purpose: legacy systems often lack them.
CREATE TABLE Txn (txn_id INTEGER, acct_id INTEGER, txn_date TEXT, amount REAL,
                  txn_type TEXT, channel TEXT, src_updated_at TEXT);
"""


def build(path: str) -> dict:
    rnd = random.Random(SEED)
    p = Path(path)
    if p.exists():
        p.unlink()
    con = sqlite3.connect(path)
    con.executescript(DDL)

    for code, (name, seg) in PRODUCTS.items():
        con.execute("INSERT INTO Product VALUES (?,?,?)", (code, name, seg))

    branches = ["DUBAI-MAIN", "ABU-DHABI", "SHARJAH", "AL-AIN"]
    cust_seg = {}
    for cid in range(1, N_CUSTOMERS + 1):
        seg = rnd.choices(SEGMENTS, SEGMENT_WEIGHTS)[0]
        cust_seg[cid] = seg
        con.execute("INSERT INTO Customer VALUES (?,?,?,?)",
                    (cid, f"Customer {cid:04d}", rnd.choice(branches), "ACTIVE"))
        con.execute("INSERT INTO Customer_Segment_Hist VALUES (?,?,?)",
                    (cid, seg, "2025-01-01"))

    # 12 customers move segment (e.g. RETAIL -> SME) part-way through the period
    movers = rnd.sample([c for c, s in cust_seg.items() if s == "RETAIL"], 12)
    mover_date = {}
    for cid in movers:
        d = START + timedelta(days=rnd.randint(8, 20))
        mover_date[cid] = d
        con.execute("INSERT INTO Customer_Segment_Hist VALUES (?,?,?)",
                    (cid, "SME", d.isoformat()))

    accounts = []  # (acct_id, cust_id, product, open_date)
    acct_id = 10000
    for cid in range(1, N_CUSTOMERS + 1):
        seg = cust_seg[cid]
        for prod in rnd.sample(SEG_PRODUCTS[seg], k=min(len(SEG_PRODUCTS[seg]), rnd.randint(1, 2))):
            acct_id += 1
            accounts.append((acct_id, cid, prod, "2025-01-01"))
            con.execute("INSERT INTO Account VALUES (?,?,?,?,?)",
                        (acct_id, cid, prod, "2025-01-01", "OPEN"))

    txn_id = 0
    rows = []
    for day in range(DAYS):
        d = START + timedelta(days=day)
        for acct, cid, prod, _ in accounts:
            seg = cust_seg[cid]
            if rnd.random() < 0.18:  # activity rate
                for _ in range(rnd.randint(1, 3)):
                    txn_id += 1
                    lo, hi = AMOUNT_RANGE[seg]
                    amt = round(rnd.uniform(lo, hi), 2)
                    ttype = rnd.choice(["C", "D"])
                    posted = datetime(d.year, d.month, d.day, rnd.randint(6, 22), rnd.randint(0, 59))
                    rows.append([txn_id, acct, d.isoformat(), amt, ttype,
                                 rnd.choice(CHANNELS), posted.isoformat(sep=" ")])

    # --- injected problems -------------------------------------------------
    # 1) late-arriving: 40 txns are posted 2-4 days after their txn_date
    late_pool = rnd.sample(range(len(rows)), 60)
    late = []
    for i in late_pool:
        d0 = date.fromisoformat(rows[i][2])
        posted = datetime(d0.year, d0.month, d0.day, 3, 0) + timedelta(days=rnd.randint(2, 4))
        if posted.date() < START + timedelta(days=DAYS):
            rows[i][6] = posted.isoformat(sep=" ")
            late.append(i)
    # 2) orphans: 8 txns reference accounts that do not exist
    orphan_idx = rnd.sample([i for i in range(len(rows)) if i not in late], 8)
    for i in orphan_idx:
        rows[i][1] = 99000 + rnd.randint(1, 50)
    # 3) duplicates: 15 txn rows appear twice (same txn_id, same values)
    dup_idx = rnd.sample([i for i in range(len(rows)) if i not in orphan_idx], 15)
    for i in dup_idx:
        rows.append(list(rows[i]))

    con.executemany("INSERT INTO Txn VALUES (?,?,?,?,?,?,?)", rows)
    con.commit()
    stats = {
        "customers": N_CUSTOMERS,
        "accounts": len(accounts),
        "txn_rows_in_legacy": len(rows),
        "unique_txn_ids": txn_id,
        "injected_duplicates": len(dup_idx),
        "injected_orphans": len(orphan_idx),
        "injected_late_arrivals": len(late),
        "segment_movers": len(movers),
    }
    con.close()
    return stats


if __name__ == "__main__":
    out = sys.argv[1] if len(sys.argv) > 1 else "data/legacy.db"
    Path(out).parent.mkdir(parents=True, exist_ok=True)
    print(build(out))
