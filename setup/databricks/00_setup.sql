-- =====================================================================================
-- Databricks one-time setup for workflow 2 (run once in the SQL editor, top to bottom,
-- with "Run all"). Everything lives in Databricks' own storage (Unity Catalog), so the
-- serverless jobs need no S3 access and no network-policy changes.
--
--   workspace.barclays_pov.handoff         volume: Airflow uploads the day here (s3_land)
--                                          and downloads the result from here (sf_load)
--   txn_deduped .. txn_curated             one Delta table per step (t1 .. t5)
--   fx_rates, customer_dim                 reference data, seeded below
-- Safe to re-run: reference tables are rebuilt, step tables are only created if missing.
-- =====================================================================================

CREATE SCHEMA IF NOT EXISTS workspace.barclays_pov;
CREATE VOLUME IF NOT EXISTS workspace.barclays_pov.handoff;

-- ---------- t1: deduplicated (still contains PII) ----------
CREATE TABLE IF NOT EXISTS workspace.barclays_pov.txn_deduped (
    txn_id BIGINT, txn_ref STRING, account_id BIGINT, account_number STRING, sort_code STRING,
    customer_name STRING, counterparty_name STRING, txn_type STRING, channel STRING,
    amount DECIMAL(18,2), currency STRING, description STRING,
    txn_ts TIMESTAMP_NTZ, booking_date DATE, created_ts TIMESTAMP_NTZ, _batch_id STRING
);

-- ---------- t2: PII masked. From here on there's no raw account number or name. ----------
CREATE TABLE IF NOT EXISTS workspace.barclays_pov.txn_masked (
    txn_id BIGINT, txn_ref STRING, account_id BIGINT, account_number_masked STRING, sort_code STRING,
    customer_name STRING, counterparty_name STRING, txn_type STRING, channel STRING,
    amount DECIMAL(18,2), currency STRING, description STRING,
    txn_ts TIMESTAMP_NTZ, booking_date DATE, created_ts TIMESTAMP_NTZ, _batch_id STRING
);

-- ---------- t3: + GBP amounts ----------
CREATE TABLE IF NOT EXISTS workspace.barclays_pov.txn_gbp (
    txn_id BIGINT, txn_ref STRING, account_id BIGINT, account_number_masked STRING, sort_code STRING,
    customer_name STRING, counterparty_name STRING, txn_type STRING, channel STRING,
    amount DECIMAL(18,2), currency STRING, fx_rate DECIMAL(18,8), amount_gbp DECIMAL(18,2), description STRING,
    txn_ts TIMESTAMP_NTZ, booking_date DATE, created_ts TIMESTAMP_NTZ, _batch_id STRING
);

-- ---------- t4: + customer segment and home branch ----------
CREATE TABLE IF NOT EXISTS workspace.barclays_pov.txn_enriched (
    txn_id BIGINT, txn_ref STRING, account_id BIGINT, account_number_masked STRING, sort_code STRING,
    customer_name STRING, counterparty_name STRING, txn_type STRING, channel STRING,
    amount DECIMAL(18,2), currency STRING, fx_rate DECIMAL(18,8), amount_gbp DECIMAL(18,2),
    customer_segment STRING, home_branch STRING, description STRING,
    txn_ts TIMESTAMP_NTZ, booking_date DATE, created_ts TIMESTAMP_NTZ, _batch_id STRING
);

-- ---------- t5: final output (exported to the volume for Airflow) ----------
CREATE TABLE IF NOT EXISTS workspace.barclays_pov.txn_curated (
    txn_id BIGINT, txn_ref STRING, account_id BIGINT, account_number_masked STRING, sort_code STRING,
    customer_name STRING, counterparty_name STRING, txn_type STRING, channel STRING,
    amount DECIMAL(18,2), currency STRING, fx_rate DECIMAL(18,8), amount_gbp DECIMAL(18,2),
    customer_segment STRING, home_branch STRING, large_txn_flag BOOLEAN, description STRING,
    txn_ts TIMESTAMP_NTZ, booking_date DATE, created_ts TIMESTAMP_NTZ, _batch_id STRING,
    _processed_at TIMESTAMP_NTZ
);

-- ---------- Reference: daily FX rates (GBP per 1 unit), 2026-10-01 .. 2027-12-31 ----------
-- Synthetic rates that move up to +/-1.5% day to day. GBP is always 1.
-- t3_fx_to_gbp fails if a currency has no rate for the day.
CREATE OR REPLACE TABLE workspace.barclays_pov.fx_rates AS
SELECT t.rate_date,
       c.currency,
       CAST(CASE WHEN c.currency = 'GBP' THEN 1
                 ELSE round(c.base * (1 + 0.015 * sin(dayofyear(t.rate_date) / 7.0 + c.phase)), 8) END
            AS DECIMAL(18,8)) AS gbp_per_unit,
       'POV_SYNTHETIC' AS source
  FROM (SELECT explode(sequence(DATE'2026-10-01', DATE'2027-12-31', INTERVAL 1 DAY)) AS rate_date) t
 CROSS JOIN VALUES ('GBP', 1.0D,    0.0D),
                   ('EUR', 0.85D,   1.0D),
                   ('USD', 0.79D,   2.0D),
                   ('CHF', 0.90D,   3.0D),
                   ('JPY', 0.0052D, 4.0D) AS c(currency, base, phase);

-- ---------- Reference: customer segment + home branch for accounts 1..1000 ----------
CREATE OR REPLACE TABLE workspace.barclays_pov.customer_dim AS
SELECT id AS account_id,
       CASE id % 10 WHEN 0 THEN 'PRIVATE' WHEN 1 THEN 'BUSINESS'
                    WHEN 2 THEN 'PREMIER' WHEN 3 THEN 'PREMIER'
                    ELSE 'RETAIL' END AS customer_segment,
       concat('BR', lpad(CAST(id % 25 + 1 AS STRING), 3, '0')) AS home_branch
  FROM range(1, 1001);

-- Checks: expect 2285 and 1000.
SELECT (SELECT COUNT(*) FROM workspace.barclays_pov.fx_rates)     AS fx_rates,
       (SELECT COUNT(*) FROM workspace.barclays_pov.customer_dim) AS customer_dim;
