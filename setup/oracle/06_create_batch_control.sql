-- =====================================================================================
-- Workflow 5: Oracle nightly batch control table, watched by ora_batch_sensor.
-- Run as the oracle_default user (DBeaver: Cmd+Enter per block).
-- The sensor passes when today's row (UTC date) has STATUS = 'COMPLETE'.
-- =====================================================================================

CREATE TABLE POV_BATCH_CONTROL (
    BATCH_ID      NUMBER(10)    NOT NULL,
    BATCH_DATE    DATE          NOT NULL,
    STATUS        VARCHAR2(10)  NOT NULL,   -- RUNNING / COMPLETE
    COMPLETED_TS  TIMESTAMP(6),
    CONSTRAINT POV_BATCH_CONTROL_PK PRIMARY KEY (BATCH_ID)
);

-- ---------- Demo step A: the nightly batch starts (sensor keeps waiting) ----------
INSERT INTO POV_BATCH_CONTROL (BATCH_ID, BATCH_DATE, STATUS)
VALUES ((SELECT NVL(MAX(BATCH_ID), 0) + 1 FROM POV_BATCH_CONTROL),
        TRUNC(SYS_EXTRACT_UTC(SYSTIMESTAMP)), 'RUNNING');
COMMIT;

-- ---------- Demo step B: the batch finishes (sensor passes within a minute) ----------
UPDATE POV_BATCH_CONTROL
   SET STATUS = 'COMPLETE', COMPLETED_TS = SYS_EXTRACT_UTC(SYSTIMESTAMP)
 WHERE BATCH_DATE = TRUNC(SYS_EXTRACT_UTC(SYSTIMESTAMP)) AND STATUS = 'RUNNING';
COMMIT;

-- ---------- Reset today (to demo again) ----------
DELETE FROM POV_BATCH_CONTROL WHERE BATCH_DATE = TRUNC(SYS_EXTRACT_UTC(SYSTIMESTAMP));
COMMIT;

-- ---------- Look ----------
SELECT * FROM POV_BATCH_CONTROL ORDER BY BATCH_ID DESC;
