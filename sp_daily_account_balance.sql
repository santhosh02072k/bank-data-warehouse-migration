-- REPRESENTATIVE legacy T-SQL (SQL Server), written for this project to show the
-- kind of logic that gets migrated. NOT executed on SQL Server (none available).
-- It is the business rule that docs/MIGRATION_NOTES.md maps to warehouse SQL.
CREATE PROCEDURE dbo.sp_daily_account_balance
    @as_of_date DATE
AS
BEGIN
    SET NOCOUNT ON;

    -- latest copy of each txn (legacy table has duplicates), valid accounts only
    ;WITH d AS (
        SELECT t.txn_id, t.acct_id, t.txn_date, t.amount, t.txn_type,
               ROW_NUMBER() OVER (PARTITION BY t.txn_id ORDER BY t.src_updated_at DESC) AS rn
        FROM dbo.Txn t
        WHERE t.txn_date <= @as_of_date
    )
    SELECT  a.acct_id,
            ISNULL(SUM(CASE WHEN d.txn_type = 'C' THEN d.amount
                            WHEN d.txn_type = 'D' THEN -d.amount END), 0) AS balance,
            COUNT(*) AS txn_count,
            GETDATE() AS calculated_at
    FROM dbo.Account a
    LEFT JOIN d ON d.acct_id = a.acct_id AND d.rn = 1 AND d.amount > 0
    GROUP BY a.acct_id;
END
