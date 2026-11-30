"""
### Oracle TRANSACTIONS -> Iceberg (S3) -> Databricks -> Snowflake

Daily at 03:00 London time, processes **yesterday's** transactions.

| Task | Does | Writes |
|---|---|---|
| `ora_extract` | Pull the day from Oracle `POV_TRANSACTIONS` | S3 staging file |
| `s3_land` | Add the day to Iceberg | `landing.transactions` |
| `t1_dedupe` | Drop double-recorded transactions | `landing.txn_deduped` |
| `t2_mask_pii` | Mask account numbers, hide names | `landing.txn_masked` |
| `t3_fx_to_gbp` | Convert amounts to GBP | `landing.txn_gbp` |
| `t4_enrich_customer` | Add segment and home branch | `landing.txn_enriched` |
| `t5_flag_large_txn` | Flag `amount_gbp > 10,000` | `landing.txn_curated` |
| `sf_load` | Load the day into Snowflake | `POV_TRANSACTIONS` |
| `recon_counts` | Oracle vs Snowflake counts, fail on mismatch | |

Databricks is compute only: each job reads one Iceberg table and writes the next.
Every step replaces just one day, so reruns never create duplicates.
Setup: `setup/SETUP_GUIDE_WF2.md`.
"""

from datetime import timedelta

import pendulum
from airflow.providers.databricks.operators.databricks import DatabricksRunNowOperator
from airflow.sdk import chain, dag, task

ORACLE_CONN_ID = "oracle_default"
SNOWFLAKE_CONN_ID = "snowflake_default"
AWS_CONN_ID = "aws_default"
DATABRICKS_CONN_ID = "databricks_default"

LOCAL_TZ = "Europe/London"
ORACLE_TABLE = "POV_TRANSACTIONS"
S3_BUCKET = "barclays-pov-lake-vansh"
STAGING_PREFIX = "iceberg/landing/_staging/transactions"
ICEBERG_LANDING_TABLE = "landing.transactions"
ICEBERG_CURATED_TABLE = "landing.txn_curated"
SNOWFLAKE_STAGING_TABLE = "SANDBOX.VANSHTULI.POV_TRANSACTIONS_STG"
SNOWFLAKE_TARGET_TABLE = "SANDBOX.VANSHTULI.POV_TRANSACTIONS"

# ora_extract picks the day once; every later task reads it from there.
BOOKING_DATE = "{{ ti.xcom_pull(task_ids='ora_extract')['booking_date'] }}"

ORACLE_COLUMNS = [
    "TXN_ID", "TXN_REF", "ACCOUNT_ID", "ACCOUNT_NUMBER", "SORT_CODE", "CUSTOMER_NAME",
    "COUNTERPARTY_NAME", "TXN_TYPE", "CHANNEL", "AMOUNT", "CURRENCY", "DESCRIPTION",
    "TXN_TS", "BOOKING_DATE", "CREATED_TS",
]  # fmt: skip

# No raw ACCOUNT_NUMBER here: only the masked one reaches Snowflake.
SNOWFLAKE_COLUMNS = [
    "TXN_ID", "TXN_REF", "ACCOUNT_ID", "ACCOUNT_NUMBER_MASKED", "SORT_CODE", "CUSTOMER_NAME",
    "COUNTERPARTY_NAME", "TXN_TYPE", "CHANNEL", "AMOUNT", "CURRENCY", "FX_RATE", "AMOUNT_GBP",
    "CUSTOMER_SEGMENT", "HOME_BRANCH", "LARGE_TXN_FLAG", "DESCRIPTION", "TXN_TS",
    "BOOKING_DATE", "CREATED_TS",
]  # fmt: skip


def get_iceberg_table(name: str):
    """Open an Iceberg table via the Glue catalog, using aws_default's credentials."""
    from airflow.providers.amazon.aws.hooks.base_aws import AwsBaseHook
    from pyiceberg.catalog import load_catalog

    aws = AwsBaseHook(aws_conn_id=AWS_CONN_ID, client_type="glue")
    creds = aws.get_credentials()
    catalog = load_catalog(
        "glue",
        **{
            "type": "glue",
            "client.region": aws.conn_region_name,
            "client.access-key-id": creds.access_key,
            "client.secret-access-key": creds.secret_key,
            "client.session-token": creds.token,
        },
    )
    return catalog.load_table(name)


class DatabricksRunNowWithAwsCreds(DatabricksRunNowOperator):
    """Run a Databricks job and pass it short-lived AWS credentials from aws_default.

    The jobs run on serverless compute, which has no AWS access of its own. The
    credentials are added at run time, so they never appear in Airflow's rendered templates.
    """

    def execute(self, context):
        from airflow.providers.amazon.aws.hooks.base_aws import AwsBaseHook

        creds = AwsBaseHook(aws_conn_id=AWS_CONN_ID, client_type="sts").get_credentials()
        self.job_parameters = {
            **self.job_parameters,
            "aws_access_key_id": creds.access_key,
            "aws_secret_access_key": creds.secret_key,
            "aws_session_token": creds.token or "",
        }
        return super().execute(context)


def databricks_step(task_id: str) -> DatabricksRunNowOperator:
    """Run the Databricks job `wf2_<task_id>` for the booking date."""
    return DatabricksRunNowWithAwsCreds(
        task_id=task_id,
        databricks_conn_id=DATABRICKS_CONN_ID,
        job_name=f"wf2_{task_id}",
        job_parameters={"booking_date": BOOKING_DATE},
        deferrable=True,  # wait in the triggerer, not on a worker
    )


@dag(
    schedule="0 3 * * *",
    start_date=pendulum.datetime(2026, 11, 1, tz=LOCAL_TZ),
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 2, "retry_delay": timedelta(minutes=5)},
    doc_md=__doc__,
    tags=["barclays-pov", "oracle", "iceberg", "databricks", "snowflake"],
)
def transactions_oracle_to_snowflake():

    @task
    def ora_extract(dag_run, run_id: str) -> dict:
        import io

        import oracledb
        import pyarrow as pa
        import pyarrow.parquet as pq
        from airflow.providers.amazon.aws.hooks.s3 import S3Hook
        from airflow.providers.oracle.hooks.oracle import OracleHook

        oracledb.defaults.fetch_decimals = True  # exact money amounts, not floats

        # Yesterday in London time. Manual runs may have no logical_date, so fall back to run_after.
        run_date = pendulum.instance(dag_run.logical_date or dag_run.run_after).in_timezone(LOCAL_TZ)
        booking_date = run_date.subtract(days=1).to_date_string()

        rows = OracleHook(oracle_conn_id=ORACLE_CONN_ID).get_records(
            f"SELECT {', '.join(ORACLE_COLUMNS)} FROM {ORACLE_TABLE} "
            "WHERE BOOKING_DATE = TO_DATE(:booking_date, 'YYYY-MM-DD')",
            parameters={"booking_date": booking_date},
        )
        records = [dict(zip([c.lower() for c in ORACLE_COLUMNS], row)) for row in rows]
        for r in records:
            r["booking_date"] = r["booking_date"].date()  # Oracle DATE arrives as a datetime

        # Too big for XCom: stage in S3 and pass on the key.
        key = f"{STAGING_PREFIX}/booking_date={booking_date}/{run_id}.parquet"
        buffer = io.BytesIO()
        pq.write_table(pa.Table.from_pylist(records), buffer)
        S3Hook(aws_conn_id=AWS_CONN_ID).load_bytes(buffer.getvalue(), key=key, bucket_name=S3_BUCKET, replace=True)

        print(f"Staged {len(records)} rows for {booking_date} at s3://{S3_BUCKET}/{key}")
        return {"booking_date": booking_date, "rows": len(records), "staging_key": key}

    @task
    def s3_land(extract: dict, run_id: str) -> None:
        import io

        import pyarrow as pa
        import pyarrow.parquet as pq
        from airflow.providers.amazon.aws.hooks.s3 import S3Hook
        from pyiceberg.expressions import EqualTo

        body = S3Hook(aws_conn_id=AWS_CONN_ID).get_key(extract["staging_key"], S3_BUCKET).get()["Body"].read()
        records = [{**r, "_batch_id": run_id} for r in pq.read_table(io.BytesIO(body)).to_pylist()]

        # Replace just this day, so a rerun never duplicates it.
        table = get_iceberg_table(ICEBERG_LANDING_TABLE)
        day = EqualTo("booking_date", extract["booking_date"])
        if records:
            table.overwrite(pa.Table.from_pylist(records, schema=table.schema().as_arrow()), overwrite_filter=day)
        else:
            table.delete(delete_filter=day)
        print(f"Landed {len(records)} rows in {ICEBERG_LANDING_TABLE}")

    @task
    def sf_load(ti) -> None:
        from airflow.providers.snowflake.hooks.snowflake import SnowflakeHook
        from pyiceberg.expressions import EqualTo
        from snowflake.connector.pandas_tools import write_pandas

        booking_date = ti.xcom_pull(task_ids="ora_extract")["booking_date"]

        df = get_iceberg_table(ICEBERG_CURATED_TABLE).scan(row_filter=EqualTo("booking_date", booking_date)).to_pandas()
        df.columns = df.columns.str.upper()
        df = df[SNOWFLAKE_COLUMNS]

        # Bulk-load into staging (emptied first), then swap the day into the target
        # in one transaction: DELETE the day, INSERT it from staging.
        snowflake = SnowflakeHook(snowflake_conn_id=SNOWFLAKE_CONN_ID)
        database, schema, table = SNOWFLAKE_STAGING_TABLE.split(".")
        with snowflake.get_conn() as conn:
            write_pandas(
                conn, df, table_name=table, database=database, schema=schema,
                quote_identifiers=False, overwrite=True, use_logical_type=True,
            )  # fmt: skip
        snowflake.run(
            [
                f"DELETE FROM {SNOWFLAKE_TARGET_TABLE} WHERE BOOKING_DATE = %(booking_date)s",
                f"INSERT INTO {SNOWFLAKE_TARGET_TABLE} ({', '.join(SNOWFLAKE_COLUMNS)}, _LOADED_AT) "
                f"SELECT {', '.join(SNOWFLAKE_COLUMNS)}, CURRENT_TIMESTAMP() FROM {SNOWFLAKE_STAGING_TABLE}",
            ],
            parameters={"booking_date": booking_date},
            autocommit=False,
        )
        print(f"Loaded {len(df)} rows for {booking_date} into {SNOWFLAKE_TARGET_TABLE}")

    @task
    def recon_counts(ti) -> None:
        from airflow.providers.oracle.hooks.oracle import OracleHook
        from airflow.providers.snowflake.hooks.snowflake import SnowflakeHook

        booking_date = ti.xcom_pull(task_ids="ora_extract")["booking_date"]

        # Snowflake is deduplicated, so compare it with Oracle's DISTINCT transactions.
        oracle_rows, oracle_distinct = OracleHook(oracle_conn_id=ORACLE_CONN_ID).get_first(
            f"SELECT COUNT(*), COUNT(DISTINCT TXN_REF) FROM {ORACLE_TABLE} "
            "WHERE BOOKING_DATE = TO_DATE(:booking_date, 'YYYY-MM-DD')",
            parameters={"booking_date": booking_date},
        )
        snowflake_rows = SnowflakeHook(snowflake_conn_id=SNOWFLAKE_CONN_ID).get_first(
            f"SELECT COUNT(*) FROM {SNOWFLAKE_TARGET_TABLE} WHERE BOOKING_DATE = %(booking_date)s",
            parameters={"booking_date": booking_date},
        )[0]

        print(
            f"{booking_date}: Oracle {oracle_rows} rows / {oracle_distinct} distinct transactions "
            f"({oracle_rows - oracle_distinct} double-recorded), Snowflake {snowflake_rows} rows"
        )
        if snowflake_rows != oracle_distinct:
            raise ValueError(f"Mismatch for {booking_date}: Oracle {oracle_distinct}, Snowflake {snowflake_rows}")

    # Fixed order: dedupe first, mask PII before anything else, convert to GBP before the 10k flag.
    extracted = ora_extract()
    chain(
        extracted,
        s3_land(extracted),
        databricks_step("t1_dedupe"),
        databricks_step("t2_mask_pii"),
        databricks_step("t3_fx_to_gbp"),
        databricks_step("t4_enrich_customer"),
        databricks_step("t5_flag_large_txn"),
        sf_load(),
        recon_counts(),
    )


transactions_oracle_to_snowflake()
