-- =====================================================================================
-- Snowflake: tables for workflow 2. Same role, schema and Airflow login as workflow 1
-- (01_create_tables.sql). Nothing else to set up: no admin, no integrations.
-- Run in a Snowsight worksheet, top to bottom.
-- =====================================================================================

USE ROLE VANSHTULI;
USE SCHEMA SANDBOX.VANSHTULI;

-- Staging: sf_load empties it and bulk-loads one booking day per run.
CREATE TRANSIENT TABLE IF NOT EXISTS SANDBOX.VANSHTULI.POV_TRANSACTIONS_STG (
    TXN_ID                 NUMBER(38,0),
    TXN_REF                VARCHAR(40),
    ACCOUNT_ID             NUMBER(38,0),
    ACCOUNT_NUMBER_MASKED  VARCHAR(8),
    SORT_CODE              VARCHAR(8),
    CUSTOMER_NAME          VARCHAR(100),
    COUNTERPARTY_NAME      VARCHAR(100),
    TXN_TYPE               VARCHAR(6),
    CHANNEL                VARCHAR(10),
    AMOUNT                 NUMBER(18,2),
    CURRENCY               VARCHAR(3),
    FX_RATE                NUMBER(18,8),
    AMOUNT_GBP             NUMBER(18,2),
    CUSTOMER_SEGMENT       VARCHAR(20),
    HOME_BRANCH            VARCHAR(10),
    LARGE_TXN_FLAG         BOOLEAN,
    DESCRIPTION            VARCHAR(200),
    TXN_TS                 TIMESTAMP_NTZ,
    BOOKING_DATE           DATE,
    CREATED_TS             TIMESTAMP_NTZ
);

-- Destination: sf_load replaces one BOOKING_DATE per run (DELETE + INSERT in one transaction).
CREATE TABLE IF NOT EXISTS SANDBOX.VANSHTULI.POV_TRANSACTIONS (
    TXN_ID                 NUMBER(38,0)  NOT NULL,
    TXN_REF                VARCHAR(40)   NOT NULL,
    ACCOUNT_ID             NUMBER(38,0),
    ACCOUNT_NUMBER_MASKED  VARCHAR(8),               -- ****1234
    SORT_CODE              VARCHAR(8),
    CUSTOMER_NAME          VARCHAR(100),             -- always [REDACTED]
    COUNTERPARTY_NAME      VARCHAR(100),             -- always [REDACTED]
    TXN_TYPE               VARCHAR(6),
    CHANNEL                VARCHAR(10),
    AMOUNT                 NUMBER(18,2),             -- original currency
    CURRENCY               VARCHAR(3),
    FX_RATE                NUMBER(18,8),             -- GBP per 1 unit of CURRENCY on BOOKING_DATE
    AMOUNT_GBP             NUMBER(18,2),
    CUSTOMER_SEGMENT       VARCHAR(20),
    HOME_BRANCH            VARCHAR(10),
    LARGE_TXN_FLAG         BOOLEAN,                  -- AMOUNT_GBP > 10,000, for compliance review
    DESCRIPTION            VARCHAR(200),
    TXN_TS                 TIMESTAMP_NTZ,            -- UTC
    BOOKING_DATE           DATE          NOT NULL,
    CREATED_TS             TIMESTAMP_NTZ,            -- UTC
    _LOADED_AT             TIMESTAMP_LTZ,            -- when Airflow loaded the row
    CONSTRAINT POV_TRANSACTIONS_PK PRIMARY KEY (TXN_REF)
);

SHOW TABLES LIKE 'POV_TRANSACTIONS%' IN SCHEMA SANDBOX.VANSHTULI;   -- expect 2 rows

-- After a DAG run: roughly 2,004 transactions per day, about 60 flagged, 0 duplicates
-- SELECT BOOKING_DATE, COUNT(*) AS TXNS, COUNT_IF(LARGE_TXN_FLAG) AS FLAGGED,
--        COUNT(*) - COUNT(DISTINCT TXN_REF) AS DUPLICATES
--   FROM SANDBOX.VANSHTULI.POV_TRANSACTIONS GROUP BY 1 ORDER BY 1;
-- The 4 threshold edge cases (USD 12,000 is NOT flagged, EUR 12,500 is):
-- SELECT TXN_REF, CURRENCY, AMOUNT, FX_RATE, AMOUNT_GBP, LARGE_TXN_FLAG
--   FROM SANDBOX.VANSHTULI.POV_TRANSACTIONS WHERE TXN_REF LIKE '%EDGE%' ORDER BY BOOKING_DATE, TXN_REF;
