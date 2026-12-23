import hashlib
from datetime import date

import duckdb

import dq
import pipeline
import reconcile


def q(wh, sql, *params):
    con = duckdb.connect(wh, read_only=True)
    try:
        return con.execute(sql, list(params)).fetchall()
    finally:
        con.close()


def fact_checksum(wh):
    rows = q(wh, "SELECT txn_id, date_key, customer_key, amount, signed_amount FROM dw.fact_txn ORDER BY txn_id")
    return hashlib.md5(repr(rows).encode()).hexdigest(), len(rows)


def test_all_batches_succeed(built):
    assert all(r["status"] == "SUCCESS" for r in built["results"]), built["results"]


def test_every_extracted_row_is_accounted_for(built):
    for r in built["results"]:
        assert r["rows_extracted"] == r["rows_loaded"] + r["rows_duplicate"] + r["rows_rejected"]


def test_duplicates_and_orphans_are_caught_and_logged(built):
    s = built["stats"]
    dups = q(built["wh"], "SELECT COUNT(*) FROM audit.rejects WHERE reason='DUPLICATE'")[0][0]
    orphans = q(built["wh"], "SELECT COUNT(*) FROM audit.rejects WHERE reason='ORPHAN_ACCOUNT'")[0][0]
    assert dups == s["injected_duplicates"]
    assert orphans == s["injected_orphans"]


def test_late_arriving_facts_land_on_their_real_txn_date(built):
    rows = q(built["wh"], """
        SELECT f.date_key, strftime(CAST(f.src_updated_at AS DATE), '%Y%m%d')::INT AS posted_key
        FROM dw.fact_txn f WHERE f.is_late_arriving""")
    assert len(rows) > 0
    assert all(date_key < posted_key for date_key, posted_key in rows)
    assert len(rows) == sum(r["rows_late_arriving"] for r in built["results"])


def test_scd2_keeps_segment_history(built):
    wh = built["wh"]
    movers = q(wh, "SELECT cust_id FROM dw.dim_customer GROUP BY cust_id HAVING COUNT(*) = 2")
    assert len(movers) == built["stats"]["segment_movers"]
    # facts before the move are RETAIL, facts after are SME, for the same customer
    rows = q(wh, """
        SELECT c.segment, MIN(d.full_date), MAX(d.full_date)
        FROM dw.fact_txn f JOIN dw.dim_customer c USING (customer_key)
        JOIN dw.dim_date d USING (date_key)
        WHERE c.cust_id IN (SELECT cust_id FROM dw.dim_customer GROUP BY cust_id HAVING COUNT(*)=2)
        GROUP BY c.segment""")
    seg = {r[0]: (r[1], r[2]) for r in rows}
    assert set(seg) == {"RETAIL", "SME"}
    assert seg["RETAIL"][0] < seg["SME"][1]


def test_rerun_of_a_batch_is_idempotent(built):
    before = fact_checksum(built["wh"])
    res = pipeline.run_batch(built["wh"], built["legacy"], date(2026, 1, 10), rerun=True)
    assert res["status"] == "SUCCESS"
    assert fact_checksum(built["wh"]) == before


def test_normal_rerun_without_new_data_loads_nothing(built):
    res = pipeline.run_batch(built["wh"], built["legacy"], date(2026, 1, 30))
    assert res["status"] == "SUCCESS" and res["rows_extracted"] == 0


def test_reconciliation_ties_out(built):
    res = reconcile.reconcile(built["wh"], built["legacy"])
    assert res["ok"], res["issues"]
    assert res["rows"]["unexplained"] == 0


def test_reconciliation_detects_a_tampered_amount(built, tmp_path):
    import shutil
    wh2 = str(tmp_path / "tampered.duckdb")
    shutil.copy(built["wh"], wh2)
    con = duckdb.connect(wh2)
    con.execute("UPDATE dw.fact_txn SET amount = amount + 10, signed_amount = signed_amount + 10 "
                "WHERE txn_id = (SELECT MIN(txn_id) FROM dw.fact_txn WHERE txn_type='C')")
    con.close()
    res = reconcile.reconcile(wh2, built["legacy"])
    assert not res["ok"]
    assert res["balance_mismatches"] >= 1


def test_quality_gate_rolls_back_a_bad_batch(built, tmp_path, monkeypatch):
    import shutil
    import sqlite3
    wh2, lg2 = str(tmp_path / "w.duckdb"), str(tmp_path / "l.db")
    shutil.copy(built["wh"], wh2)
    shutil.copy(built["legacy"], lg2)
    # a new late-posted row with a bad type, plus a forced failing critical check
    c = sqlite3.connect(lg2)
    c.execute("INSERT INTO Txn VALUES (999001, 10001, '2026-01-30', 50.0, 'C', 'ATM', '2026-01-31 09:00:00')")
    c.commit()
    c.close()
    before = fact_checksum(wh2)
    monkeypatch.setattr(dq, "CHECKS", dq.CHECKS + [dq.Check("forced_failure", "critical", "SELECT 1")])
    res = pipeline.run_batch(wh2, lg2, date(2026, 1, 31))
    assert res["status"] == "FAILED" and "forced_failure" in res["message"]
    assert fact_checksum(wh2) == before  # nothing from the failed batch was kept
    log = q(wh2, "SELECT status FROM audit.load_log WHERE batch_id='2026-01-31'")
    assert log == [("FAILED",)]


def test_dq_checks_all_pass_on_final_warehouse(built):
    con = duckdb.connect(built["wh"], read_only=True)
    results = dq.run_checks(con)
    con.close()
    assert dq.critical_failures(results) == []
