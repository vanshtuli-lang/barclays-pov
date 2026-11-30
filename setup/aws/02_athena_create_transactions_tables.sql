-- =====================================================================================
-- AWS: Iceberg tables for workflow 2, in the SAME Glue database ("landing") and the SAME
-- S3 prefix (iceberg/landing/) as workflow 1's landing.accounts. No new databases.
-- Run in the Athena query editor (engine v3) as your own AWS user.
-- Bucket: barclays-pov-lake-vansh (same bucket as landing.accounts). Run each statement separately.
--
--   landing.transactions    raw Oracle extract                          written by Airflow (s3_land)
--   landing.txn_deduped     t1 output                                   written by Databricks
--   landing.txn_masked      t2 output (no raw account numbers / names)  written by Databricks
--   landing.txn_gbp         t3 output                                   written by Databricks
--   landing.txn_enriched    t4 output                                   written by Databricks
--   landing.txn_curated     t5 output, loaded into Snowflake            written by Databricks
--   landing.fx_rates        daily GBP rates                             seeded below
--   landing.customer_dim    customer segment + home branch              seeded below
--
-- Every transaction table is partitioned by booking_date. Each step replaces one day's
-- partition, so reruns never duplicate data.
-- =====================================================================================

-- ---------- Raw extract (contains PII) ----------
CREATE TABLE landing.transactions (
    `txn_id`             bigint,
    `txn_ref`            string,
    `account_id`         bigint,
    `account_number`     string,
    `sort_code`          string,
    `customer_name`      string,
    `counterparty_name`  string,
    `txn_type`           string,
    `channel`            string,
    `amount`             decimal(18,2),
    `currency`           string,
    `description`        string,
    `txn_ts`             timestamp,
    `booking_date`       date,
    `created_ts`         timestamp,
    `_batch_id`          string
)
PARTITIONED BY (booking_date)
LOCATION 's3://barclays-pov-lake-vansh/iceberg/landing/transactions/'
TBLPROPERTIES ('table_type' = 'ICEBERG', 'format' = 'parquet', 'write_compression' = 'zstd');

-- ---------- t1: deduplicated (still contains PII) ----------
CREATE TABLE landing.txn_deduped (
    `txn_id`             bigint,
    `txn_ref`            string,
    `account_id`         bigint,
    `account_number`     string,
    `sort_code`          string,
    `customer_name`      string,
    `counterparty_name`  string,
    `txn_type`           string,
    `channel`            string,
    `amount`             decimal(18,2),
    `currency`           string,
    `description`        string,
    `txn_ts`             timestamp,
    `booking_date`       date,
    `created_ts`         timestamp,
    `_batch_id`          string
)
PARTITIONED BY (booking_date)
LOCATION 's3://barclays-pov-lake-vansh/iceberg/landing/txn_deduped/'
TBLPROPERTIES ('table_type' = 'ICEBERG', 'format' = 'parquet', 'write_compression' = 'zstd');

-- ---------- t2: PII masked. From here on there's no raw account number or name. ----------
CREATE TABLE landing.txn_masked (
    `txn_id`                 bigint,
    `txn_ref`                string,
    `account_id`             bigint,
    `account_number_masked`  string,
    `sort_code`              string,
    `customer_name`          string,
    `counterparty_name`      string,
    `txn_type`               string,
    `channel`                string,
    `amount`                 decimal(18,2),
    `currency`               string,
    `description`            string,
    `txn_ts`                 timestamp,
    `booking_date`           date,
    `created_ts`             timestamp,
    `_batch_id`              string
)
PARTITIONED BY (booking_date)
LOCATION 's3://barclays-pov-lake-vansh/iceberg/landing/txn_masked/'
TBLPROPERTIES ('table_type' = 'ICEBERG', 'format' = 'parquet', 'write_compression' = 'zstd');

-- ---------- t3: + GBP amounts ----------
CREATE TABLE landing.txn_gbp (
    `txn_id`                 bigint,
    `txn_ref`                string,
    `account_id`             bigint,
    `account_number_masked`  string,
    `sort_code`              string,
    `customer_name`          string,
    `counterparty_name`      string,
    `txn_type`               string,
    `channel`                string,
    `amount`                 decimal(18,2),
    `currency`               string,
    `fx_rate`                decimal(18,8),
    `amount_gbp`             decimal(18,2),
    `description`            string,
    `txn_ts`                 timestamp,
    `booking_date`           date,
    `created_ts`             timestamp,
    `_batch_id`              string
)
PARTITIONED BY (booking_date)
LOCATION 's3://barclays-pov-lake-vansh/iceberg/landing/txn_gbp/'
TBLPROPERTIES ('table_type' = 'ICEBERG', 'format' = 'parquet', 'write_compression' = 'zstd');

-- ---------- t4: + customer segment and home branch ----------
CREATE TABLE landing.txn_enriched (
    `txn_id`                 bigint,
    `txn_ref`                string,
    `account_id`             bigint,
    `account_number_masked`  string,
    `sort_code`              string,
    `customer_name`          string,
    `counterparty_name`      string,
    `txn_type`               string,
    `channel`                string,
    `amount`                 decimal(18,2),
    `currency`               string,
    `fx_rate`                decimal(18,8),
    `amount_gbp`             decimal(18,2),
    `customer_segment`       string,
    `home_branch`            string,
    `description`            string,
    `txn_ts`                 timestamp,
    `booking_date`           date,
    `created_ts`             timestamp,
    `_batch_id`              string
)
PARTITIONED BY (booking_date)
LOCATION 's3://barclays-pov-lake-vansh/iceberg/landing/txn_enriched/'
TBLPROPERTIES ('table_type' = 'ICEBERG', 'format' = 'parquet', 'write_compression' = 'zstd');

-- ---------- t5: final output, loaded into Snowflake by sf_load ----------
CREATE TABLE landing.txn_curated (
    `txn_id`                 bigint,
    `txn_ref`                string,
    `account_id`             bigint,
    `account_number_masked`  string,
    `sort_code`              string,
    `customer_name`          string,
    `counterparty_name`      string,
    `txn_type`               string,
    `channel`                string,
    `amount`                 decimal(18,2),
    `currency`               string,
    `fx_rate`                decimal(18,8),
    `amount_gbp`             decimal(18,2),
    `customer_segment`       string,
    `home_branch`            string,
    `large_txn_flag`         boolean,
    `description`            string,
    `txn_ts`                 timestamp,
    `booking_date`           date,
    `created_ts`             timestamp,
    `_batch_id`              string,
    `_processed_at`          timestamp
)
PARTITIONED BY (booking_date)
LOCATION 's3://barclays-pov-lake-vansh/iceberg/landing/txn_curated/'
TBLPROPERTIES ('table_type' = 'ICEBERG', 'format' = 'parquet', 'write_compression' = 'zstd');

-- ---------- Reference: daily FX rates (GBP per 1 unit of currency) ----------
CREATE TABLE landing.fx_rates (
    `rate_date`     date,
    `currency`      string,
    `gbp_per_unit`  decimal(18,8),
    `source`        string
)
LOCATION 's3://barclays-pov-lake-vansh/iceberg/landing/fx_rates/'
TBLPROPERTIES ('table_type' = 'ICEBERG', 'format' = 'parquet', 'write_compression' = 'zstd');

-- Synthetic rates for 2026-10-01 .. 2027-12-31 that move up to +/-1.5% day to day.
-- GBP is always 1. t3_fx_to_gbp fails if a currency has no rate for the day.
INSERT INTO landing.fx_rates
SELECT d AS rate_date,
       c.currency,
       CAST(CASE WHEN c.currency = 'GBP' THEN 1
                 ELSE round(c.base * (1 + 0.015 * sin(day_of_year(d) / 7.0 + c.phase)), 8) END
            AS decimal(18,8)) AS gbp_per_unit,
       'POV_SYNTHETIC' AS source
  FROM UNNEST(sequence(DATE '2026-10-01', DATE '2027-12-31', INTERVAL '1' DAY)) AS t(d)
 CROSS JOIN (VALUES ('GBP', 1.0E0,    0.0E0),
                    ('EUR', 0.85E0,   1.0E0),
                    ('USD', 0.79E0,   2.0E0),
                    ('CHF', 0.90E0,   3.0E0),
                    ('JPY', 0.0052E0, 4.0E0)) AS c(currency, base, phase);

-- ---------- Reference: customer segment + home branch per account ----------
CREATE TABLE landing.customer_dim (
    `account_id`        bigint,
    `customer_segment`  string,
    `home_branch`       string
)
LOCATION 's3://barclays-pov-lake-vansh/iceberg/landing/customer_dim/'
TBLPROPERTIES ('table_type' = 'ICEBERG', 'format' = 'parquet', 'write_compression' = 'zstd');

-- Accounts 1..1000, same branch codes as POV_ACCOUNTS.
INSERT INTO landing.customer_dim
SELECT CAST(n AS bigint) AS account_id,
       CASE n % 10 WHEN 0 THEN 'PRIVATE' WHEN 1 THEN 'BUSINESS'
                   WHEN 2 THEN 'PREMIER' WHEN 3 THEN 'PREMIER'
                   ELSE 'RETAIL' END AS customer_segment,
       'BR' || lpad(CAST(n % 25 + 1 AS varchar), 3, '0') AS home_branch
  FROM UNNEST(sequence(1, 1000)) AS t(n);

-- Checks: expect 2,285 rates (457 days x 5) and 1,000 customers.
-- SELECT COUNT(*) FROM landing.fx_rates;
-- SELECT COUNT(*) FROM landing.customer_dim;
-- After a DAG run:
-- SELECT booking_date, COUNT(*), SUM(CASE WHEN large_txn_flag THEN 1 ELSE 0 END) AS flagged
--   FROM landing.txn_curated GROUP BY 1 ORDER BY 1;
