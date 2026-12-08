"""
### Workflow 5: Wait for the data, then run

No fixed time. Starts when workflow 1 (`oracle_accounts_incremental`) updates the `pov_accounts`
asset, or manually. Two **deferrable** sensors then wait **in parallel** for today's inputs. While
they wait, they run in the triggerer and use no worker slot (grid shows `deferred`).

| Task | Operator | What it does |
|---|---|---|
| `s3_iceberg_sensor` | `S3KeySensor` (deferrable) | Waits for a data file for today in the Iceberg table `landing.wf5_inbound` |
| `ora_batch_sensor` | `SqlSensor` (deferrable) | Waits for today's row in Oracle `POV_BATCH_CONTROL` with `STATUS = 'COMPLETE'` |
| `list_s3_files` | `S3ListOperator` | Lists today's Iceberg data files and sends them to XCom |
| `get_oracle_batch` | `SQLExecuteQueryOperator` | Reads today's batch ID and completion time and sends them to XCom |
| `log_arrivals` | `@task` | Combines both results and logs what arrived and how long the run waited |

No custom code connects to S3 or Oracle: the provider operators handle connections, templating,
deferral and XCom. Every "wait" setting is defined once in `default_args`, and each operator picks up
only the settings it accepts.

Both sensors check every minute and give up after 60 minutes. Giving up, or a real error such as bad
credentials, marks the sensor **failed** so the problem is visible.

"Today" is the run's date in UTC. Setup and demo steps: `setup/SETUP_GUIDE_WF5_WF6.md`.
"""

from datetime import timedelta

import pendulum
from airflow.providers.amazon.aws.operators.s3 import S3ListOperator
from airflow.providers.amazon.aws.sensors.s3 import S3KeySensor
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
from airflow.providers.common.sql.sensors.sql import SqlSensor
from airflow.sdk import Asset, cross_downstream, dag, task

AWS_CONN_ID = "aws_default"
ORACLE_CONN_ID = "oracle_default"

S3_BUCKET = "barclays-pov-lake-vansh"
# Data folder of the Iceberg table landing.wf5_inbound, partitioned by load_date
# (setup/aws/04_athena_wf5_inbound.sql). A new day's data lands under .../load_date=<day>/.
ICEBERG_DATA_PREFIX = "iceberg/landing/wf5_inbound/data/"
ORACLE_BATCH_TABLE = "POV_BATCH_CONTROL"

# The day we wait for: the run's date, UTC, YYYY-MM-DD.
LOAD_DATE = "{{ dag_run.run_after | ds }}"
# Any data file in today's partition, e.g. .../data/load_date=2026-12-08/00000-0-abc.parquet
TODAYS_FILES = f"{ICEBERG_DATA_PREFIX}*load_date={LOAD_DATE}/*.parquet"
TODAYS_BATCH = (
    f"FROM {ORACLE_BATCH_TABLE} "
    "WHERE BATCH_DATE = TO_DATE(:load_date, 'YYYY-MM-DD') AND STATUS = 'COMPLETE'"
)


@dag(
    schedule=[Asset(name="pov_accounts")],  # published by workflow 1
    start_date=pendulum.datetime(2026, 11, 1, tz="Europe/London"),
    catchup=False,
    max_active_runs=1,
    default_args={
        "retries": 2,
        "retry_delay": timedelta(minutes=5),
        # Sensor settings, defined once. Each operator picks up only the settings it accepts.
        "deferrable": True,  # wait in the triggerer, not on a worker
        "poke_interval": 60,  # seconds between checks
        "timeout": 60 * 60,  # give up after 60 minutes
    },
    doc_md=__doc__,
    tags=["barclays-pov", "sensors", "deferrable", "s3", "iceberg", "oracle"],
)
def wait_for_s3_and_oracle():

    s3_iceberg_sensor = S3KeySensor(
        task_id="s3_iceberg_sensor",
        aws_conn_id=AWS_CONN_ID,
        bucket_name=S3_BUCKET,
        bucket_key=TODAYS_FILES,
        wildcard_match=True,
    )

    # Passes as soon as the first cell is non-zero.
    ora_batch_sensor = SqlSensor(
        task_id="ora_batch_sensor",
        conn_id=ORACLE_CONN_ID,
        sql=f"SELECT COUNT(*) {TODAYS_BATCH}",
        parameters={"load_date": LOAD_DATE},
    )

    list_s3_files = S3ListOperator(
        task_id="list_s3_files",
        aws_conn_id=AWS_CONN_ID,
        bucket=S3_BUCKET,
        prefix=TODAYS_FILES,
        apply_wildcard=True,
    )

    get_oracle_batch = SQLExecuteQueryOperator(
        task_id="get_oracle_batch",
        conn_id=ORACLE_CONN_ID,
        sql=f"SELECT BATCH_ID, TO_CHAR(COMPLETED_TS, 'YYYY-MM-DD HH24:MI:SS') {TODAYS_BATCH} "
        "ORDER BY COMPLETED_TS DESC FETCH FIRST 1 ROWS ONLY",
        parameters={"load_date": LOAD_DATE},
    )

    @task
    def log_arrivals(files: list[str], batch_rows: list, dag_run) -> dict:
        batch_id, completed_ts = batch_rows[0]
        waited = pendulum.now("UTC") - dag_run.start_date

        print(f"Both inputs ready after waiting {waited.in_words()}")
        for f in files:
            print(f"  S3 Iceberg file: s3://{S3_BUCKET}/{f}")
        print(f"  Oracle batch:    BATCH_ID={batch_id}, completed {completed_ts}")

        return {"files": files, "oracle_batch_id": batch_id, "waited_seconds": int(waited.total_seconds())}

    cross_downstream([s3_iceberg_sensor, ora_batch_sensor], [list_s3_files, get_oracle_batch])
    log_arrivals(list_s3_files.output, get_oracle_batch.output)


wait_for_s3_and_oracle()
