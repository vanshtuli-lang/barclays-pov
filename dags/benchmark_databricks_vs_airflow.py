"""
### Workflow 3: Benchmark, Databricks vs Airflow native compute

Run on demand. Pick the dataset when triggering (`100k`, `500k`, `1m`, Iceberg tables `landing.bench_txn_<dataset>`).

The same 4 steps run on two engines **in parallel**:
1. Remove duplicates (on `txn_id`)
2. Convert to GBP (daily FX rate)
3. Add customer details (segment per account)
4. Daily account balances (group by account, day)

| Task | Does |
|---|---|
| `dbx_handoff` → `dbx_run` | Path A: upload the dataset to the Databricks volume, run job `wf3_benchmark` (Spark, serverless) |
| `native_run` | Path B: read Iceberg and run the steps with Polars on the Astro worker |
| `compare` | Outputs identical? Time, rows/sec, estimated cost. Printed in the log, saved nowhere |

Demo only: cost rates are trigger-time params (placeholders), not real billing.
Setup: `setup/SETUP_GUIDE_WF3.md`.
"""

import io
import json
import time

import pendulum
import polars as pl
import pyarrow.parquet as pq
import requests
from airflow.providers.amazon.aws.hooks.base_aws import AwsBaseHook
from airflow.providers.databricks.hooks.databricks import DatabricksHook
from airflow.providers.databricks.operators.databricks import DatabricksRunNowOperator
from airflow.sdk import Param, dag, task
from pyiceberg.catalog import load_catalog

AWS_CONN_ID = "aws_default"
DATABRICKS_CONN_ID = "databricks_default"

# Unity Catalog volume both engines can see. Airflow drops the input parquet here,
# the Databricks notebook writes its result JSON back to the same folder.
HANDOFF = "/Volumes/workspace/barclays_pov/handoff/benchmark"

# Synthetic customer segments. Account N gets SEGMENTS[N % 4]; the notebook uses the same rule.
SEGMENTS = ["RETAIL", "PREMIER", "BUSINESS", "PRIVATE"]

# Rows printed in the side-by-side table at the end of the run.
REPORT_KEYS = ["rows_in", "rows_out", "txns_after_dedupe", "total_gbp", "cold_seconds", "seconds", "wall_seconds",
               "rows_per_sec", "est_cost_usd"]  # fmt: skip


def read_iceberg(dataset: str):
    """Load landing.bench_txn_<dataset> into memory as an Arrow table.

    Glue is the Iceberg catalog. We borrow credentials from the Airflow AWS connection
    so nothing is hard-coded and the same code works locally and on Astro.
    """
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
    return catalog.load_table(f"landing.bench_txn_{dataset}").scan().to_arrow()


def databricks_file(path: str, data: bytes | None = None) -> bytes | None:
    """Read or write one file in a Databricks volume through the Files REST API.

    Pass `data` to upload, leave it out to download. Host and token come from the
    Databricks connection, so this is the same auth the operator uses.
    """
    conn = DatabricksHook(databricks_conn_id=DATABRICKS_CONN_ID).databricks_conn
    host = conn.host if conn.host.startswith("http") else f"https://{conn.host}"
    headers = {"Authorization": f"Bearer {conn.password or conn.extra_dejson.get('token')}"}
    url = f"{host.rstrip('/')}/api/2.0/fs/files{path}"

    if data is None:
        resp = requests.get(url, headers=headers, timeout=120)
        resp.raise_for_status()
        return resp.content

    resp = requests.put(f"{url}?overwrite=true", headers=headers, data=data, timeout=300)
    resp.raise_for_status()
    return None


def databricks_file_exists(path: str) -> bool:
    """True if the file is already in the Databricks volume (Files API HEAD request)."""
    conn = DatabricksHook(databricks_conn_id=DATABRICKS_CONN_ID).databricks_conn
    host = conn.host if conn.host.startswith("http") else f"https://{conn.host}"
    headers = {"Authorization": f"Bearer {conn.password or conn.extra_dejson.get('token')}"}
    resp = requests.head(f"{host.rstrip('/')}/api/2.0/fs/files{path}", headers=headers, timeout=30)
    if resp.status_code == 404:
        return False

    resp.raise_for_status()
    return True


@dag(
    schedule=None,
    start_date=pendulum.datetime(2026, 11, 1, tz="Europe/London"),
    catchup=False,
    default_args={"retries": 2},
    params={
        "dataset": Param("100k", enum=["100k", "500k", "1m"], description="Which Iceberg table to benchmark"),
        "dbx_usd_per_hour": Param(1.0, type="number", description="Placeholder: Databricks serverless $/hour"),
        "worker_usd_per_hour": Param(0.2, type="number", description="Placeholder: Astro worker $/hour"),
    },
    doc_md=__doc__,
    tags=["barclays-pov", "benchmark", "databricks", "iceberg"],
)
def benchmark_databricks_vs_airflow():

    # ---------- Path A: Databricks (Spark, serverless) ----------

    @task
    def dbx_handoff(params) -> str:
        """Copy the dataset into the Databricks volume.

        Serverless compute has no access to our S3 bucket, so Airflow reads the Iceberg
        table and uploads it as one parquet file. This is setup, not part of the benchmark,
        so it isn't counted in either engine's time.
        """
        dataset = params["dataset"]
        path = f"{HANDOFF}/{dataset}.parquet"

        # The seed data never changes, so upload each dataset only once.
        # Delete the file from the volume after a re-seed to force a fresh upload.
        if databricks_file_exists(path):
            print(f"{path} already in the volume, skipping upload")
        else:
            buffer = io.BytesIO()
            pq.write_table(read_iceberg(dataset), buffer)
            databricks_file(path, buffer.getvalue())
            print(f"Uploaded {path}")

        # Unique per run so two triggers on the same dataset don't read each other's results.
        return f"{dataset}_{int(time.time())}"

    run_tag = dbx_handoff()

    # deferrable=True: once the job is submitted the worker slot is released and the
    # triggerer polls Databricks. We aren't paying for an idle Airflow worker while Spark runs.
    dbx_run = DatabricksRunNowOperator(
        task_id="dbx_run",
        databricks_conn_id=DATABRICKS_CONN_ID,
        job_name="wf3_benchmark",
        job_parameters={"dataset": "{{ params.dataset }}", "run_tag": run_tag},
        deferrable=True,
        polling_period_seconds=2,  # default is 30s, which can add up to 30s to the task after the job finishes
    )

    # ---------- Path B: Airflow native (Polars on the worker) ----------

    @task
    def native_run(params) -> dict:
        """The same 4 steps as setup/databricks/notebooks/wf3_benchmark.py, in Polars.

        If you change a step here, change it in the notebook too, otherwise
        `compare` will (correctly) report the outputs as different.
        """
        # Timer includes the Iceberg read. Spark's timer includes its parquet read, so it's like for like.
        start = time.time()
        txns = pl.from_arrow(read_iceberg(params["dataset"])).with_columns(pl.col("amount").cast(pl.Float64))

        # 1. The source deliberately contains repeated txn_ids. Keep one of each.
        deduped = txns.unique(subset="txn_id")

        # 2. FX rate per day. Stand-in formula (0.78 to 0.80 by day of month) so both engines
        #    get identical rates without needing a shared FX table.
        fx = deduped.select("txn_date").unique().with_columns(
            fx_rate=0.78 + (pl.col("txn_date").dt.day() % 5) * 0.005
        )
        gbp = deduped.join(fx, on="txn_date").with_columns(amount_gbp=(pl.col("amount") * pl.col("fx_rate")).round(2))

        # 3. 10,000 synthetic customers, one per account_id. Left join so no transaction is dropped.
        customers = pl.DataFrame(
            {"account_id": range(1, 10001), "customer_segment": [SEGMENTS[i % 4] for i in range(1, 10001)]},
            schema={"account_id": pl.Int64, "customer_segment": pl.String},
        )
        enriched = gbp.join(customers, on="account_id", how="left")

        # 4. One row per account per day: total GBP moved and how many transactions.
        daily = enriched.group_by("account_id", "customer_segment", "txn_date").agg(
            daily_balance=pl.col("amount_gbp").sum(), txn_count=pl.len()
        )
        seconds = time.time() - start

        # Same shape as the JSON the notebook writes, so compare can treat both the same way.
        return {
            "engine": "airflow_native",
            "dataset": params["dataset"],
            "rows_in": txns.height,
            "rows_out": daily.height,
            "txns_after_dedupe": int(daily["txn_count"].sum()),
            "total_gbp": round(daily["daily_balance"].sum(), 2),
            "seconds": round(seconds, 2),
        }

    native = native_run()

    # ---------- Both paths meet here ----------

    @task
    def compare(native: dict, run_tag: str, params, ti) -> dict:
        """Check both engines produced the same answer, then put time and cost side by side."""
        dbx = json.loads(databricks_file(f"{HANDOFF}/result_{run_tag}.json"))

        # Two clocks per engine:
        #   seconds      = time spent on the 4 steps only (measured inside each engine)
        #   wall_seconds = time you actually wait and pay for. For Databricks that's the whole
        #                  job run, including serverless startup. For Polars there's no startup.
        run = DatabricksHook(databricks_conn_id=DATABRICKS_CONN_ID).get_run(ti.xcom_pull(task_ids="dbx_run", key="run_id"))
        dbx["wall_seconds"] = round((run["end_time"] - run["start_time"]) / 1000, 2)
        native["wall_seconds"] = native["seconds"]
        native["cold_seconds"] = native["seconds"]  # Polars runs once; there is nothing to warm up

        # Row counts must match exactly. The GBP total gets a £1 tolerance because Spark and
        # Polars add up floats in a different order, which moves the last few pennies.
        identical = (
            dbx["rows_out"] == native["rows_out"]
            and dbx["txns_after_dedupe"] == native["txns_after_dedupe"]
            and abs(dbx["total_gbp"] - native["total_gbp"]) < 1.0
        )

        # Throughput uses compute time; cost uses wall time, because that's what gets billed.
        rates = {"databricks": params["dbx_usd_per_hour"], "airflow_native": params["worker_usd_per_hour"]}
        for r in (dbx, native):
            r["rows_per_sec"] = round(r["rows_in"] / r["seconds"]) if r["seconds"] else None
            r["est_cost_usd"] = round(r["wall_seconds"] / 3600 * rates[r["engine"]], 4)

        lines = [
            f"Benchmark: dataset={params['dataset']}  outputs identical: {identical}",
            f"{'':<20}{'databricks':>16}{'airflow_native':>16}",
        ]
        lines += [f"{key:<20}{dbx[key]!s:>16}{native[key]!s:>16}" for key in REPORT_KEYS]
        print("\n".join(lines))

        return {"identical": identical, "databricks": dbx, "airflow_native": native}

    result = compare(native, run_tag)

    # compare reads dbx_run's run_id from XCom, but there's no data edge between them, so wire it explicitly.
    dbx_run >> result


benchmark_databricks_vs_airflow()
