-- =====================================================================================
-- Oracle: synthetic transactions for workflow 2 (fake data, no real customers)
--
-- POV_GENERATE_TRANSACTIONS(day) (re)creates one booking day:
--   * ~2,000 transactions spread over the day, accounts 1..1000
--   * 70% GBP, the rest EUR / USD / CHF / JPY  (exercises t3_fx_to_gbp)
--   * ~3% are worth more than GBP 10,000       (exercises t5_flag_large_txn)
--   * ~2% are recorded twice: same TXN_REF, new TXN_ID, CREATED_TS 3s later (exercises t1_dedupe)
--   * 4 fixed edge cases around the GBP 10,000 line, showing why FX must run before the flag:
--       EDGE-USD   USD 12,000.00  -> ~GBP 9,480   NOT flagged (would be wrongly flagged before FX)
--       EDGE-EUR   EUR 12,500.00  -> ~GBP 10,625  flagged
--       EDGE-GBP0  GBP 10,000.00  -> NOT flagged (rule is strictly greater than 10,000)
--       EDGE-GBP1  GBP 10,000.01  -> flagged
-- Calling it again for the same day replaces that day with identical data, so it is safe to rerun.
--
-- HOW TO RUN (3 blocks, one at a time, in order):
--   DBeaver:        click anywhere inside the block and press Ctrl+Enter (Cmd+Enter on Mac) = "Execute SQL
--                   statement". The blank line before each "/" makes DBeaver stop at END, so the "/"
--                   is never sent. Do not use Alt+X "Execute script" for blocks 1 and 2.
--   SQL Developer:  F5 "Run Script" on the whole file works as is.
--   SQL*Plus:       @05_seed_transactions.sql
-- =====================================================================================

-- ---------- BLOCK 1 of 3: create the generator procedure ----------
CREATE OR REPLACE PROCEDURE POV_GENERATE_TRANSACTIONS (
    p_booking_date IN DATE,
    p_count        IN PLS_INTEGER DEFAULT 2000
) AS
    v_day     DATE        := TRUNC(p_booking_date);
    v_tag     VARCHAR2(8) := TO_CHAR(TRUNC(p_booking_date), 'YYYYMMDD');
    v_base_id NUMBER;
BEGIN
    DELETE FROM POV_TRANSACTIONS WHERE BOOKING_DATE = v_day;
    SELECT NVL(MAX(TXN_ID), 0) INTO v_base_id FROM POV_TRANSACTIONS;
    -- 1) Regular transactions.
    --    Pseudo-random values come from ORA_HASH(day + row number + salt), a built-in SQL
    --    function that needs no grants (DBMS_RANDOM often does). The same day always
    --    produces the same data, so regenerating a day is repeatable.
    --    gbp_amount is chosen first, then converted to the transaction currency with
    --    approximate rates (the real daily rates live in reference.fx_rates).
    INSERT INTO POV_TRANSACTIONS (
        TXN_ID, TXN_REF, ACCOUNT_ID, ACCOUNT_NUMBER, SORT_CODE, CUSTOMER_NAME, COUNTERPARTY_NAME,
        TXN_TYPE, CHANNEL, AMOUNT, CURRENCY, DESCRIPTION, TXN_TS, BOOKING_DATE, CREATED_TS
    )
    SELECT v_base_id + n,
           'TXN-' || v_tag || '-' || LPAD(n, 6, '0'),
           acct,
           TO_CHAR(40000000 + acct * 1237),
           '20-' || LPAD(MOD(acct, 90) + 10, 2, '0') || '-' || LPAD(MOD(acct * 7, 90) + 10, 2, '0'),
           'Customer ' || LPAD(acct, 5, '0'),
           CASE MOD(n, 10) WHEN 0 THEN 'Tesco Stores'  WHEN 1 THEN 'Sainsburys'
                           WHEN 2 THEN 'Transport for London' WHEN 3 THEN 'Amazon UK'
                           WHEN 4 THEN 'British Gas'   WHEN 5 THEN 'HMRC'
                           WHEN 6 THEN 'James Smith'   WHEN 7 THEN 'Priya Patel'
                           WHEN 8 THEN 'Olivia Brown'  ELSE 'Mohammed Khan' END,
           CASE WHEN r_type < 0.8 THEN 'DEBIT' ELSE 'CREDIT' END,
           CASE WHEN ccy <> 'GBP'          THEN 'SWIFT'
                WHEN gbp_amount >= 10000   THEN 'CHAPS'
                WHEN r_type < 0.5          THEN 'CARD'
                WHEN r_type < 0.8          THEN 'FPS'
                ELSE 'BACS' END,
           CASE ccy WHEN 'EUR' THEN ROUND(gbp_amount / 0.85, 2)
                    WHEN 'USD' THEN ROUND(gbp_amount / 0.79, 2)
                    WHEN 'CHF' THEN ROUND(gbp_amount / 0.90, 2)
                    WHEN 'JPY' THEN ROUND(gbp_amount / 0.0052, 0)
                    ELSE gbp_amount END,
           ccy,
           CASE WHEN ccy <> 'GBP' THEN 'INTERNATIONAL PAYMENT'
                WHEN r_type < 0.5 THEN 'CARD PURCHASE'
                WHEN r_type < 0.8 THEN 'FASTER PAYMENT'
                ELSE 'DIRECT CREDIT' END,
           CAST(v_day AS TIMESTAMP) + NUMTODSINTERVAL(sec_of_day, 'SECOND'),
           v_day,
           CAST(v_day AS TIMESTAMP) + NUMTODSINTERVAL(sec_of_day + 1, 'SECOND')
      FROM (
            SELECT n, acct, r_type, sec_of_day,
                   CASE WHEN r_ccy < 0.70 THEN 'GBP' WHEN r_ccy < 0.82 THEN 'EUR'
                        WHEN r_ccy < 0.92 THEN 'USD' WHEN r_ccy < 0.96 THEN 'CHF'
                        ELSE 'JPY' END AS ccy,
                   CASE WHEN r_big < 0.03 THEN ROUND(10500 + r_amt * 239500, 2)   -- 10,500 .. 250,000
                        ELSE ROUND(1 + r_amt * 2499, 2) END AS gbp_amount        -- 1 .. 2,500
              FROM (
                    SELECT LEVEL                                                  AS n,
                           ORA_HASH(v_tag || ':' || LEVEL || ':acct', 999) + 1     AS acct,        -- 1 .. 1000
                           ORA_HASH(v_tag || ':' || LEVEL || ':type', 999999) / 1000000 AS r_type, -- 0 .. 1
                           ORA_HASH(v_tag || ':' || LEVEL || ':ccy',  999999) / 1000000 AS r_ccy,
                           ORA_HASH(v_tag || ':' || LEVEL || ':big',  999999) / 1000000 AS r_big,
                           ORA_HASH(v_tag || ':' || LEVEL || ':amt',  999999) / 1000000 AS r_amt,
                           ORA_HASH(v_tag || ':' || LEVEL || ':sec',  86399)       AS sec_of_day   -- 0 .. 86399
                      FROM DUAL
                   CONNECT BY LEVEL <= p_count
                   )
           );
    -- 2) Fixed edge cases around the GBP 10,000 threshold.
    INSERT INTO POV_TRANSACTIONS (
        TXN_ID, TXN_REF, ACCOUNT_ID, ACCOUNT_NUMBER, SORT_CODE, CUSTOMER_NAME, COUNTERPARTY_NAME,
        TXN_TYPE, CHANNEL, AMOUNT, CURRENCY, DESCRIPTION, TXN_TS, BOOKING_DATE, CREATED_TS
    )
    SELECT v_base_id + p_count + e.k,
           'TXN-' || v_tag || '-' || e.edge_ref,
           e.acct, TO_CHAR(40000000 + e.acct * 1237), '20-45-67',
           'Customer ' || LPAD(e.acct, 5, '0'), e.cpty, 'DEBIT', e.chan, e.amt, e.ccy,
           'THRESHOLD TEST', CAST(v_day AS TIMESTAMP) + NUMTODSINTERVAL(12, 'HOUR'),
           v_day, CAST(v_day AS TIMESTAMP) + NUMTODSINTERVAL(12, 'HOUR') + NUMTODSINTERVAL(1, 'SECOND')
      FROM (SELECT 1 AS k, 'EDGE-USD'  AS edge_ref, 101 AS acct, 'Acme Corp Inc'    AS cpty, 'SWIFT' AS chan, 12000.00 AS amt, 'USD' AS ccy FROM DUAL UNION ALL
            SELECT 2,      'EDGE-EUR',              102,         'Muller GmbH',             'SWIFT',         12500.00,        'EUR'        FROM DUAL UNION ALL
            SELECT 3,      'EDGE-GBP0',             103,         'Knight Frank LLP',        'CHAPS',         10000.00,        'GBP'        FROM DUAL UNION ALL
            SELECT 4,      'EDGE-GBP1',             104,         'Knight Frank LLP',        'CHAPS',         10000.01,        'GBP'        FROM DUAL) e;
    -- 3) Double-recorded transactions: about 2 percent of the day again, same TXN_REF,
    --    new TXN_ID, recorded 3 seconds later.
    SELECT MAX(TXN_ID) INTO v_base_id FROM POV_TRANSACTIONS;
    INSERT INTO POV_TRANSACTIONS (
        TXN_ID, TXN_REF, ACCOUNT_ID, ACCOUNT_NUMBER, SORT_CODE, CUSTOMER_NAME, COUNTERPARTY_NAME,
        TXN_TYPE, CHANNEL, AMOUNT, CURRENCY, DESCRIPTION, TXN_TS, BOOKING_DATE, CREATED_TS
    )
    SELECT v_base_id + ROWNUM, TXN_REF, ACCOUNT_ID, ACCOUNT_NUMBER, SORT_CODE, CUSTOMER_NAME,
           COUNTERPARTY_NAME, TXN_TYPE, CHANNEL, AMOUNT, CURRENCY, DESCRIPTION, TXN_TS, BOOKING_DATE,
           CREATED_TS + NUMTODSINTERVAL(3, 'SECOND')
      FROM POV_TRANSACTIONS
     WHERE BOOKING_DATE = v_day
       AND MOD(TXN_ID, 50) = 0;
END POV_GENERATE_TRANSACTIONS;

/

-- ---------- BLOCK 2 of 3: seed the last 14 days plus today (15 booking days) ----------
-- Tonight at 03:00 the DAG processes today. A manual run today processes yesterday.
BEGIN
    FOR d IN REVERSE 0 .. 14 LOOP
        POV_GENERATE_TRANSACTIONS(TRUNC(SYSDATE) - d);
    END LOOP;
    COMMIT;
END;

/

-- ---------- BLOCK 3 of 3: sanity check ----------
-- Expect per day: about 2,044 rows, 2,004 distinct, about 40 double-recorded
SELECT BOOKING_DATE,
       COUNT(*)                          AS ROWS_TOTAL,
       COUNT(DISTINCT TXN_REF)           AS DISTINCT_TXNS,
       COUNT(*) - COUNT(DISTINCT TXN_REF) AS DOUBLE_RECORDED
  FROM POV_TRANSACTIONS
 GROUP BY BOOKING_DATE
 ORDER BY BOOKING_DATE;

-- ---------- Optional: keep generating a new day every night ----------
-- Needs the CREATE JOB privilege. Generates today at 00:15 (database server time),
-- which the DAG picks up at 03:00 the next morning.
-- BEGIN
--     DBMS_SCHEDULER.CREATE_JOB(
--         job_name        => 'POV_DAILY_TRANSACTIONS',
--         job_type        => 'PLSQL_BLOCK',
--         job_action      => 'BEGIN POV_GENERATE_TRANSACTIONS(TRUNC(SYSDATE)); COMMIT; END;',
--         start_date      => SYSTIMESTAMP,
--         repeat_interval => 'FREQ=DAILY;BYHOUR=0;BYMINUTE=15',
--         enabled         => TRUE);
-- END;
-- /
-- Without it, generate a day by hand (works in every tool):
--   BEGIN POV_GENERATE_TRANSACTIONS(DATE '2026-12-01'); COMMIT; END;
