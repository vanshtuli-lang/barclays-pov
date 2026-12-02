-- =====================================================================================
-- Workflow 3 (benchmark): three Iceberg tables of synthetic transactions, same Glue
-- database ("landing") and bucket as workflows 1 and 2.
-- Run in the Athena query editor (engine v3), one statement at a time.
--
--   landing.bench_txn_100k    100,000 rows
--   landing.bench_txn_500k    500,000 rows
--   landing.bench_txn_1m    1,000,000 rows
--   landing.bench_txn_5m    5,000,000 rows
--
-- Columns: txn_id, account_id, txn_date, amount (USD).
-- Every column is derived from txn_id, so the data is the same on every re-seed.
-- About 1% of rows are exact duplicates (same txn_id), for the "remove duplicates" step.
-- 10,000 accounts, 30 days (Nov 2026).
-- =====================================================================================

-- ---------- 100K ----------
CREATE TABLE landing.bench_txn_100k (txn_id bigint, account_id bigint, txn_date date, amount decimal(18,2))
LOCATION 's3://barclays-pov-lake-vansh/iceberg/landing/bench_txn_100k/'
TBLPROPERTIES ('table_type' = 'ICEBERG');

INSERT INTO landing.bench_txn_100k
WITH n AS (SELECT a.x * 1000 + b.y + 1 AS id
             FROM UNNEST(sequence(0, 99)) AS a(x) CROSS JOIN UNNEST(sequence(0, 999)) AS b(y)),
     t AS (SELECT CASE WHEN id % 100 = 0 THEN id - 1 ELSE id END AS txn_id FROM n)  -- 1% duplicates
SELECT txn_id,
       txn_id % 10000 + 1,
       date_add('day', CAST(txn_id % 30 AS integer), DATE '2026-11-01'),
       CAST((txn_id * 7919) % 500000 AS decimal(18,2)) / 100
  FROM t;

-- ---------- 500K ----------
CREATE TABLE landing.bench_txn_500k (txn_id bigint, account_id bigint, txn_date date, amount decimal(18,2))
LOCATION 's3://barclays-pov-lake-vansh/iceberg/landing/bench_txn_500k/'
TBLPROPERTIES ('table_type' = 'ICEBERG');

INSERT INTO landing.bench_txn_500k
WITH n AS (SELECT a.x * 1000 + b.y + 1 AS id
             FROM UNNEST(sequence(0, 499)) AS a(x) CROSS JOIN UNNEST(sequence(0, 999)) AS b(y)),
     t AS (SELECT CASE WHEN id % 100 = 0 THEN id - 1 ELSE id END AS txn_id FROM n)
SELECT txn_id,
       txn_id % 10000 + 1,
       date_add('day', CAST(txn_id % 30 AS integer), DATE '2026-11-01'),
       CAST((txn_id * 7919) % 500000 AS decimal(18,2)) / 100
  FROM t;

-- ---------- 1M ----------
CREATE TABLE landing.bench_txn_1m (txn_id bigint, account_id bigint, txn_date date, amount decimal(18,2))
LOCATION 's3://barclays-pov-lake-vansh/iceberg/landing/bench_txn_1m/'
TBLPROPERTIES ('table_type' = 'ICEBERG');

INSERT INTO landing.bench_txn_1m
WITH n AS (SELECT a.x * 1000 + b.y + 1 AS id
             FROM UNNEST(sequence(0, 999)) AS a(x) CROSS JOIN UNNEST(sequence(0, 999)) AS b(y)),
     t AS (SELECT CASE WHEN id % 100 = 0 THEN id - 1 ELSE id END AS txn_id FROM n)
SELECT txn_id,
       txn_id % 10000 + 1,
       date_add('day', CAST(txn_id % 30 AS integer), DATE '2026-11-01'),
       CAST((txn_id * 7919) % 500000 AS decimal(18,2)) / 100
  FROM t;

-- ---------- 5M (three-way cross join: Athena's sequence() is capped at 10,000 entries) ----------
CREATE TABLE landing.bench_txn_5m (txn_id bigint, account_id bigint, txn_date date, amount decimal(18,2))
LOCATION 's3://barclays-pov-lake-vansh/iceberg/landing/bench_txn_5m/'
TBLPROPERTIES ('table_type' = 'ICEBERG');

INSERT INTO landing.bench_txn_5m
WITH n AS (SELECT a.x * 1000000 + b.y * 1000 + c.z + 1 AS id
             FROM UNNEST(sequence(0, 4)) AS a(x)
            CROSS JOIN UNNEST(sequence(0, 999)) AS b(y)
            CROSS JOIN UNNEST(sequence(0, 999)) AS c(z)),
     t AS (SELECT CASE WHEN id % 100 = 0 THEN id - 1 ELSE id END AS txn_id FROM n)
SELECT txn_id,
       txn_id % 10000 + 1,
       date_add('day', CAST(txn_id % 30 AS integer), DATE '2026-11-01'),
       CAST((txn_id * 7919) % 500000 AS decimal(18,2)) / 100
  FROM t;

-- ---------- Check: expect 100000 / 500000 / 1000000 / 5000000 rows, and 99000 / 495000 / 990000 / 4950000 distinct ----------
SELECT '100k' AS ds, COUNT(*) AS row_count, COUNT(DISTINCT txn_id) AS distinct_txns FROM landing.bench_txn_100k
UNION ALL SELECT '500k', COUNT(*), COUNT(DISTINCT txn_id) FROM landing.bench_txn_500k
UNION ALL SELECT '1m',   COUNT(*), COUNT(DISTINCT txn_id) FROM landing.bench_txn_1m
UNION ALL SELECT '5m',   COUNT(*), COUNT(DISTINCT txn_id) FROM landing.bench_txn_5m;
