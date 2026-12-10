-- =====================================================================================
-- Workflow 4 (data quality benchmark, dbt vs Airflow native): seed the data in Snowflake.
-- Run once in a Snowsight worksheet, top to bottom, as role VANSHTULI (same as 01_create_tables.sql).
-- All names start with DQ_, so nothing clashes with the POV_ tables. Takes under a minute on X-Small.
--
--   DQ_ACCOUNTS    10,000 accounts (clean): the "real accounts" for the orphan check
--   DQ_TXN         5,001,250 transactions with known data quality errors
--   DQ_TXN_100K / _500K / _1M / _5M
--                  views on DQ_TXN: the first 100K / 500K / 1M / 5M txn_ids. The DAG's `dataset` param picks one.
--
-- The errors grow with the data: in every block of 4,000 txn_ids there is exactly 1 error per check,
-- so 1 per 1,000 rows overall. Each check uses its own position in the block, so they never overlap:
--
--   position in block (MOD(txn_id, 4000))
--     1    1. Missing values   one required column NULL (rotates AMOUNT / CURRENCY / ACCOUNT_ID / TXN_DATE)
--   101    2. Duplicate IDs    the row appears twice
--   201    3. Orphan records   ACCOUNT_ID 900,000+ (no such account)
--   301    4. Valid ranges     AMOUNT -50, or TXN_DATE 2030-01-01 (alternating)
--
--   dataset    rows (incl. duplicates)   errors per check   errors in total
--   100k          100,025                     25                  100
--   500k          500,125                    125                  500
--   1m          1,000,250                    250                1,000
--   5m          5,001,250                  1,250                5,000
--
-- Everything else is clean: ACCOUNT_ID 1..10,000, TXN_DATE in Nov 2026, AMOUNT 0.01..5,000.00, CURRENCY GBP/EUR/USD.
-- Every value is derived from TXN_ID, so re-running this file gives identical data.
-- =====================================================================================

USE ROLE VANSHTULI;
USE SCHEMA SANDBOX.VANSHTULI;

-- ---------- Accounts ----------
CREATE OR REPLACE TABLE DQ_ACCOUNTS AS
SELECT ROW_NUMBER() OVER (ORDER BY SEQ4())::NUMBER(38,0) AS ACCOUNT_ID
  FROM TABLE(GENERATOR(ROWCOUNT => 10000));

-- ---------- Transactions, with the errors ----------
-- pos = position in the 4,000-row block (which check, if any), blk = which block (rotates the error's column).
CREATE OR REPLACE TABLE DQ_TXN AS
WITH n AS (SELECT ROW_NUMBER() OVER (ORDER BY SEQ4()) AS txn_id FROM TABLE(GENERATOR(ROWCOUNT => 5000000))),
     -- 2. Duplicate IDs: position 101 of every block appears a second time
     t AS (SELECT txn_id, MOD(txn_id, 4000) AS pos, FLOOR(txn_id / 4000) AS blk
             FROM (SELECT txn_id FROM n UNION ALL SELECT txn_id FROM n WHERE MOD(txn_id, 4000) = 101))
SELECT txn_id::NUMBER(38,0) AS TXN_ID,
       CASE WHEN pos = 1 AND MOD(blk, 4) = 2 THEN NULL                    -- 1. missing
            WHEN pos = 201 THEN 900000 + txn_id                           -- 3. orphan
            ELSE MOD(txn_id, 10000) + 1 END::NUMBER(38,0) AS ACCOUNT_ID,
       CASE WHEN pos = 1 AND MOD(blk, 4) = 3 THEN NULL                    -- 1. missing
            WHEN pos = 301 AND MOD(blk, 2) = 1 THEN '2030-01-01'::DATE    -- 4. out of range
            ELSE DATEADD(day, MOD(txn_id, 30), '2026-11-01'::DATE) END AS TXN_DATE,
       CASE WHEN pos = 1 AND MOD(blk, 4) = 0 THEN NULL                    -- 1. missing
            WHEN pos = 301 AND MOD(blk, 2) = 0 THEN -50                   -- 4. out of range
            ELSE (MOD(txn_id * 7919, 500000) + 1) / 100 END::NUMBER(18,2) AS AMOUNT,
       CASE WHEN pos = 1 AND MOD(blk, 4) = 1 THEN NULL                    -- 1. missing
            ELSE DECODE(MOD(txn_id, 3), 0, 'GBP', 1, 'EUR', 'USD') END::VARCHAR(3) AS CURRENCY
  FROM t;

-- ---------- The 4 dataset sizes: views on the same table ----------
CREATE OR REPLACE VIEW DQ_TXN_100K AS SELECT * FROM DQ_TXN WHERE TXN_ID <= 100000;
CREATE OR REPLACE VIEW DQ_TXN_500K AS SELECT * FROM DQ_TXN WHERE TXN_ID <= 500000;
CREATE OR REPLACE VIEW DQ_TXN_1M   AS SELECT * FROM DQ_TXN WHERE TXN_ID <= 1000000;
CREATE OR REPLACE VIEW DQ_TXN_5M   AS SELECT * FROM DQ_TXN;

-- ---------- Check: 25 / 125 / 250 / 1,250 in every error column (1 per 4,000 rows) ----------
SELECT ds, COUNT(*) AS row_count,
       COUNT(*) - COUNT(DISTINCT TXN_ID) AS duplicate_ids,
       COUNT_IF(ACCOUNT_ID IS NULL) + COUNT_IF(TXN_DATE IS NULL) + COUNT_IF(AMOUNT IS NULL) + COUNT_IF(CURRENCY IS NULL) AS missing_values,
       COUNT_IF(ACCOUNT_ID > 10000) AS orphan_records,
       COUNT_IF(NOT (AMOUNT BETWEEN 0.01 AND 10000 AND TXN_DATE BETWEEN '2026-11-01' AND '2026-11-30')) AS valid_ranges
  FROM (SELECT '100k' AS ds, * FROM DQ_TXN_100K
        UNION ALL SELECT '500k', * FROM DQ_TXN_500K
        UNION ALL SELECT '1m', * FROM DQ_TXN_1M
        UNION ALL SELECT '5m', * FROM DQ_TXN_5M)
 GROUP BY ds
 ORDER BY row_count;
