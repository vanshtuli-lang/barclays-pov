"""
### Workflow 5: Wait for the data, then run

No fixed time. Starts when workflow 1 (`oracle_accounts_incremental`) updates the `pov_accounts`
asset, or manually. Then two sensors wait **in parallel** for today's inputs:

| Task | Waits for | How |
|---|---|---|
| `s3_iceberg_sensor` | A data file for today in the Iceberg table `landing.wf5_inbound` | Deferrable S3KeySensor (no worker slot while waiting) |
| `ora_batch_sensor` | Today's row in Oracle `POV_BATCH_CONTROL` with `STATUS = 'COMPLETE'` | SqlSensor in reschedule mode (frees the worker between checks) |
| `all_ready` | Both sensors succeeded | Gate (`all_success`) |
| `log_arrivals` | | Logs what arrived: S3 files + sizes, Oracle batch ID, wait time |

Both sensors check every minute and give up after 60 minutes. Giving up marks them **skipped, not failed**
(`soft_fail`), and everything downstream is skipped too.

"Today" is the run's date in UTC. Setup and demo steps: `setup/SETUP_GUIDE_WF5_WF6.md`.
"""

from datetime import timedelta

import pendulum
from airflow.providers.amazon.aws.sensors.s3 import S3KeySensor
from airflow.providers.common.sql.sensors.sql import SqlSensor
from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.sdk import Asset, dag, task

AWS_CONN_ID = "aws_default"
ORACLE_CONN_ID = "oracle_default"

S3_BUCKET = "barclays-pov-lake-vansh"
# Data folder of the Iceberg table landing.wf5_inbound, partitioned by load_date
# (setup/aws/04_athena_wf5_inbound.sql). A new day's data lands under .../load_date=<day>/.
ICEBERG_DATA_PREFIX = "iceberg/landing/wf5_inbound/data/"
ORACLE_BATCH_TABLE = "POV_BATCH_CONTROL"

# The day we wait for: the run's date, UTC, YYYY-MM-DD.
LOAD_DATE = "{{ dag_run.run_after | ds }}"

# Sensor behaviour, in one place so it's easy to show and change in the demo.
POKE_EVERY = 60  # seconds between checks
GIVE_UP_AFTER = 60 * 60  # seconds, then the sensor is skipped (soft_fail)


@dag(
    schedule=[Asset(name="pov_accounts")],  # published by workflow 1
    start_date=pendulum.datetime(2026, 11, 1, tz="Europe/London"),
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 2, "retry_delay": timedelta(minutes=5)},
    doc_md=__doc__,
    tags=["barclays-pov", "sensors", "s3", "iceberg", "oracle"],
)
def wait_for_s3_and_oracle():

    # Matches any data file in today's partition, e.g.
    # iceberg/landing/wf5_inbound/data/load_date=2026-12-08/00000-0-abc.parquet
    s3_iceberg_sensor = S3KeySensor(
        task_id="s3_iceberg_sensor",
        aws_conn_id=AWS_CONN_ID,
        bucket_name=S3_BUCKET,
        bucket_key=f"{ICEBERG_DATA_PREFIX}*load_date={LOAD_DATE}/*.parquet",
        wildcard_match=True,
        deferrable=True,
        poke_interval=POKE_EVERY,
        timeout=GIVE_UP_AFTER,
        soft_fail=True,
    )

    # Passes as soon as the query returns a non-zero value.
    ora_batch_sensor = SqlSensor(
        task_id="ora_batch_sensor",
        conn_id=ORACLE_CONN_ID,
        sql=f"SELECT COUNT(*) FROM {ORACLE_BATCH_TABLE} "
        "WHERE BATCH_DATE = TO_DATE(:load_date, 'YYYY-MM-DD') AND STATUS = 'COMPLETE'",
        parameters={"load_date": LOAD_DATE},
        mode="reschedule",
        poke_interval=POKE_EVERY,
        timeout=GIVE_UP_AFTER,
        soft_fail=True,
    )

    all_ready = EmptyOperator(task_id="all_ready")  # default trigger rule: all_success

    @task
    def log_arrivals(dag_run) -> dict:
        from airflow.providers.amazon.aws.hooks.s3 import S3Hook
        from airflow.providers.oracle.hooks.oracle import OracleHook

        load_date = dag_run.run_after.strftime("%Y-%m-%d")

        files = [
            {"file": f["Key"], "size_bytes": f["Size"]}
            for f in S3Hook(aws_conn_id=AWS_CONN_ID).get_file_metadata(ICEBERG_DATA_PREFIX, S3_BUCKET)
            if f"load_date={load_date}/" in f["Key"] and f["Key"].endswith(".parquet")
        ]
        batch_id, completed_ts = OracleHook(oracle_conn_id=ORACLE_CONN_ID).get_first(
            f"SELECT BATCH_ID, COMPLETED_TS FROM {ORACLE_BATCH_TABLE} "
            "WHERE BATCH_DATE = TO_DATE(:load_date, 'YYYY-MM-DD') AND STATUS = 'COMPLETE' "
            "ORDER BY COMPLETED_TS DESC FETCH FIRST 1 ROWS ONLY",
            parameters={"load_date": load_date},
        )
        waited = pendulum.now("UTC") - dag_run.start_date

        print(f"Both inputs ready for {load_date} after waiting {waited.in_words()}")
        for f in files:
            print(f"  S3 Iceberg file: s3://{S3_BUCKET}/{f['file']}  ({f['size_bytes']:,} bytes)")
        print(f"  Oracle batch:    BATCH_ID={batch_id}, completed {completed_ts}")

        return {"load_date": load_date, "files": files, "oracle_batch_id": batch_id, "waited_seconds": int(waited.total_seconds())}

    [s3_iceberg_sensor, ora_batch_sensor] >> all_ready >> log_arrivals()


wait_for_s3_and_oracle()
