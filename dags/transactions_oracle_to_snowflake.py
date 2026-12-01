"""
### Oracle TRANSACTIONS -> Iceberg (S3) -> Databricks -> Snowflake

Daily at 03:00 London time, processes **yesterday's** transactions.

| Task | Does | Writes |
|---|---|---|
| `ora_extract` | Pull the day from Oracle `POV_TRANSACTIONS` | S3 staging file |
| `s3_land` | Add the day to Iceberg, hand a copy to Databricks | `landing.transactions`, Databricks volume |
| `t1_dedupe` | Drop double-recorded transactions | Databricks `barclays_pov.txn_deduped` |
| `t2_mask_pii` | Mask account numbers, hide names | Databricks `barclays_pov.txn_masked` |
| `t3_fx_to_gbp` | Convert amounts to GBP | Databricks `barclays_pov.txn_gbp` |
| `t4_enrich_customer` | Add segment and home branch | Databricks `barclays_pov.txn_enriched` |
| `t5_flag_large_txn` | Flag `amount_gbp > 10,000`, export the result | Databricks `barclays_pov.txn_curated` |
| `sf_stage` | Bring the result back to Iceberg, bulk-load Snowflake staging | `landing.txn_curated`, `POV_TRANSACTIONS_STG` |
| `sf_load` | Swap the day into the target (DELETE + INSERT, one transaction) | `POV_TRANSACTIONS` |
| `ora_count` | Count the day's rows / distinct transactions in Oracle | |
| `recon_counts` | Check Snowflake matches Oracle's distinct count, fail on mismatch | |

Iceberg in S3 holds the raw input and the final output. Databricks does the transformations
inside its own storage (serverless jobs, no access to S3 needed); Airflow moves the day in
and out through a Unity Catalog volume, using only the `databricks_default` token.
Every step replaces just one day, so reruns never create duplicates.
Setup: `setup/SETUP_GUIDE_WF2.md`.
"""

from datetime import timedelta

import pendulum
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator, SQLValueCheckOperator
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
# Unity Catalog volume used to hand the day to Databricks and get the result back
# (setup/databricks/00_setup.sql). The notebooks use the same paths.
DATABRICKS_HANDOFF = "/Volumes/workspace/barclays_pov/handoff"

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


def databricks_file(path: str, data: bytes | None = None) -> bytes | None:
    """Upload (data given) or download a file in a Databricks volume via the Files API."""
    from urllib.parse import quote

    import requests
    from airflow.providers.databricks.hooks.databricks import DatabricksHook

    conn = DatabricksHook(databricks_conn_id=DATABRICKS_CONN_ID).databricks_conn
    host = conn.host if conn.host.startswith("http") else f"https://{conn.host}"
    token = conn.password or conn.extra_dejson.get("token")
    headers = {"Authorization": f"Bearer {token}"}
    api = f"{host.rstrip('/')}/api/2.0/fs"

    if data is None:
        resp = requests.get(f"{api}/files{quote(path)}", headers=headers, timeout=120)
        resp.raise_for_status()
        return resp.content
    folder = path.rsplit("/", 1)[0]
    requests.put(f"{api}/directories{quote(folder)}", headers=headers, timeout=60).raise_for_status()
    resp = requests.put(
        f"{api}/files{quote(path)}?overwrite=true",
        headers={**headers, "Content-Type": "application/octet-stream"},
        data=data,
        timeout=120,
    )
    resp.raise_for_status()
    return None


def databricks_step(task_id: str) -> DatabricksRunNowOperator:
    """Run the Databricks job `wf2_<task_id>` for the booking date."""
    return DatabricksRunNowOperator(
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
        data = pa.Table.from_pylist(records, schema=table.schema().as_arrow())
        if records:
            table.overwrite(data, overwrite_filter=day)
        else:
            table.delete(delete_filter=day)
        print(f"Landed {len(records)} rows in {ICEBERG_LANDING_TABLE}")

        # Hand the same day to Databricks: one Parquet file in its volume, read by t1_dedupe.
        buffer = io.BytesIO()
        pq.write_table(data, buffer)
        path = f"{DATABRICKS_HANDOFF}/transactions/{extract['booking_date']}.parquet"
        databricks_file(path, buffer.getvalue())
        print(f"Uploaded the day to Databricks: {path}")

    @task
    def sf_stage(ti) -> None:
        import io

        import pyarrow.parquet as pq
        from airflow.providers.snowflake.hooks.snowflake import SnowflakeHook
        from pyiceberg.expressions import EqualTo
        from snowflake.connector.pandas_tools import write_pandas

        booking_date = ti.xcom_pull(task_ids="ora_extract")["booking_date"]

        # 1. Bring t5's result back from Databricks and store it in Iceberg (replacing the day).
        exported = pq.read_table(io.BytesIO(databricks_file(f"{DATABRICKS_HANDOFF}/curated/{booking_date}.parquet")))
        curated = get_iceberg_table(ICEBERG_CURATED_TABLE)
        schema = curated.schema().as_arrow()
        data = exported.select(schema.names).cast(schema)
        day = EqualTo("booking_date", booking_date)
        if data.num_rows:
            curated.overwrite(data, overwrite_filter=day)
        else:
            curated.delete(delete_filter=day)
        print(f"Stored {data.num_rows} rows in {ICEBERG_CURATED_TABLE}")

        # 2. Bulk-load the same rows into Snowflake staging (emptied first). sf_load swaps them in.
        df = data.to_pandas()
        df.columns = df.columns.str.upper()
        df = df[SNOWFLAKE_COLUMNS]

        database, schema, table = SNOWFLAKE_STAGING_TABLE.split(".")
        with SnowflakeHook(snowflake_conn_id=SNOWFLAKE_CONN_ID).get_conn() as conn:
            write_pandas(
                conn, df, table_name=table, database=database, schema=schema,
                quote_identifiers=False, overwrite=True, use_logical_type=True,
            )  # fmt: skip
        print(f"Staged {len(df)} rows for {booking_date} in {SNOWFLAKE_STAGING_TABLE}")

    # Swap the day into the target in one transaction: DELETE the day, INSERT it from staging.
    sf_load = SQLExecuteQueryOperator(
        task_id="sf_load",
        conn_id=SNOWFLAKE_CONN_ID,
        sql=[
            f"DELETE FROM {SNOWFLAKE_TARGET_TABLE} WHERE BOOKING_DATE = %(booking_date)s",
            f"INSERT INTO {SNOWFLAKE_TARGET_TABLE} ({', '.join(SNOWFLAKE_COLUMNS)}, _LOADED_AT) "
            f"SELECT {', '.join(SNOWFLAKE_COLUMNS)}, CURRENT_TIMESTAMP() FROM {SNOWFLAKE_STAGING_TABLE}",
        ],
        parameters={"booking_date": BOOKING_DATE},
        autocommit=False,
    )

    # Reconciliation in two steps. Snowflake is deduplicated, so compare it with Oracle's
    # DISTINCT transactions. ora_count returns [(total_rows, distinct_txns)];
    # total - distinct = double-recorded rows.
    ora_count = SQLExecuteQueryOperator(
        task_id="ora_count",
        conn_id=ORACLE_CONN_ID,
        sql=f"SELECT COUNT(*), COUNT(DISTINCT TXN_REF) FROM {ORACLE_TABLE} "
        "WHERE BOOKING_DATE = TO_DATE(:booking_date, 'YYYY-MM-DD')",
        parameters={"booking_date": BOOKING_DATE},
    )

    # Fails the run if Snowflake's count for the day != Oracle's distinct count.
    # SQLValueCheckOperator doesn't template `parameters`, so the date is rendered into the SQL.
    recon_counts = SQLValueCheckOperator(
        task_id="recon_counts",
        conn_id=SNOWFLAKE_CONN_ID,
        sql=f"SELECT COUNT(*) FROM {SNOWFLAKE_TARGET_TABLE} WHERE BOOKING_DATE = '{BOOKING_DATE}'",
        pass_value="{{ ti.xcom_pull(task_ids='ora_count')[0][1] }}",
    )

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
        sf_stage(),
        sf_load,
        ora_count,
        recon_counts,
    )


transactions_oracle_to_snowflake()
