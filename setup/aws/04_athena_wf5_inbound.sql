-- =====================================================================================
-- Workflow 5: Iceberg table watched by s3_iceberg_sensor.
-- Run in Athena (engine v3), one statement at a time.
--
-- Partitioned by load_date, so each day's insert writes its data files under
--   s3://barclays-pov-lake-vansh/iceberg/landing/wf5_inbound/data/load_date=<day>/
-- which is exactly what the sensor looks for (today = UTC date of the DAG run).
-- =====================================================================================

-- ---------- One-time: create the table (no data yet, so the sensor waits) ----------
CREATE TABLE landing.wf5_inbound (
    file_id     bigint,
    source      string,
    row_count   bigint,
    load_date   date
)
PARTITIONED BY (load_date)
LOCATION 's3://barclays-pov-lake-vansh/iceberg/landing/wf5_inbound/'
TBLPROPERTIES ('table_type' = 'ICEBERG');

-- ---------- Demo: "the file arrives" (sensor passes within a minute) ----------
INSERT INTO landing.wf5_inbound VALUES (1, 'partner_feed', 2044, current_date);

-- ---------- Reset (to demo again) ----------
-- Not DELETE: on Iceberg it only writes delete markers and the data files stay in S3, so the
-- sensor would still see them. Dropping an Iceberg table in Athena removes its files too.
-- After the DROP, run the CREATE TABLE above again.
DROP TABLE landing.wf5_inbound;

-- ---------- Look ----------
SELECT * FROM landing.wf5_inbound ORDER BY load_date DESC;
