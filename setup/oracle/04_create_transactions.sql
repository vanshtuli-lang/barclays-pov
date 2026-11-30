-- =====================================================================================
-- Oracle: source table POV_TRANSACTIONS (workflow 2)
-- Run as the schema owner (same user as the Airflow `oracle_default` connection).
-- =====================================================================================

CREATE TABLE POV_TRANSACTIONS (
    TXN_ID             NUMBER(12)     NOT NULL,                 -- surrogate key, unique per row
    TXN_REF            VARCHAR2(40)   NOT NULL,                 -- business key: a double-recorded transaction repeats it
    ACCOUNT_ID         NUMBER(10)     NOT NULL,                 -- matches POV_ACCOUNTS.ACCOUNT_ID (1..1000)
    ACCOUNT_NUMBER     VARCHAR2(8)    NOT NULL,                 -- PII: masked to ****1234 by t2_mask_pii
    SORT_CODE          VARCHAR2(8)    NOT NULL,
    CUSTOMER_NAME      VARCHAR2(100)  NOT NULL,                 -- PII: hidden by t2_mask_pii
    COUNTERPARTY_NAME  VARCHAR2(100),                           -- PII when it's a person: hidden by t2_mask_pii
    TXN_TYPE           VARCHAR2(6)    NOT NULL,                 -- DEBIT / CREDIT
    CHANNEL            VARCHAR2(10)   NOT NULL,                 -- CARD / FPS / BACS / CHAPS / SWIFT
    AMOUNT             NUMBER(18,2)   NOT NULL,                 -- in CURRENCY, always positive
    CURRENCY           VARCHAR2(3)    NOT NULL,                 -- GBP / EUR / USD / CHF / JPY
    DESCRIPTION        VARCHAR2(200),
    TXN_TS             TIMESTAMP(6)   NOT NULL,                 -- when it happened (UTC)
    BOOKING_DATE       DATE           NOT NULL,                 -- the day the DAG extracts on
    CREATED_TS         TIMESTAMP(6)   DEFAULT SYS_EXTRACT_UTC(SYSTIMESTAMP) NOT NULL,  -- when it was recorded
    CONSTRAINT POV_TRANSACTIONS_PK PRIMARY KEY (TXN_ID)
);

-- ora_extract and recon_counts both filter on BOOKING_DATE.
CREATE INDEX POV_TRANSACTIONS_BOOKING_IX ON POV_TRANSACTIONS (BOOKING_DATE);
