# Databricks notebook source
# MAGIC %md
# MAGIC ### t1_dedupe: remove double-recorded transactions
# MAGIC `landing.transactions` -> `landing.txn_deduped`, one `booking_date` per run.
# MAGIC
# MAGIC A double-recorded transaction has the same `txn_ref` but a new `txn_id`. We keep the first
# MAGIC one recorded (earliest `created_ts`, then lowest `txn_id`).

# COMMAND ----------

# MAGIC %pip install "pyiceberg[glue,pyarrow]==0.10.0" --quiet

# COMMAND ----------

# Restart Python so the freshly installed pyiceberg (and its pyarrow) are picked up.
dbutils.library.restartPython()

# COMMAND ----------

# Job parameters, all sent by Airflow (DatabricksRunNowOperator):
#   booking_date                the one day this run processes (YYYY-MM-DD)
#   aws_access_key_id / ...     short-lived credentials from Airflow's IAM role (astro-barclays-pov),
#                               so this serverless job needs no stored AWS keys of its own.
import json
from datetime import datetime, timezone
from decimal import ROUND_HALF_UP, Decimal

import pandas as pd
import pyarrow as pa
from pyiceberg.catalog import load_catalog
from pyiceberg.expressions import EqualTo

AWS_REGION = "us-east-2"
PARAMS = ("booking_date", "aws_access_key_id", "aws_secret_access_key", "aws_session_token")

for p in PARAMS:
    dbutils.widgets.text(p, "")
args = {p: dbutils.widgets.get(p) for p in PARAMS}
booking_date = args["booking_date"]
assert booking_date, "Job parameter booking_date is required (YYYY-MM-DD)"
assert args["aws_access_key_id"] and args["aws_secret_access_key"], "No AWS credentials: run this job from Airflow"

# The same Glue catalog Airflow uses: the Iceberg tables live in S3, Databricks only computes.
catalog = load_catalog(
    "glue",
    **{
        "type": "glue",
        "client.region": AWS_REGION,
        "client.access-key-id": args["aws_access_key_id"],
        "client.secret-access-key": args["aws_secret_access_key"],
        "client.session-token": args["aws_session_token"],
    },
)
day = EqualTo("booking_date", booking_date)


def read_day(name: str) -> pd.DataFrame:
    """Read one booking_date from an Iceberg table."""
    return catalog.load_table(name).scan(row_filter=day).to_pandas()


def replace_day(name: str, df: pd.DataFrame) -> int:
    """Replace one booking_date in an Iceberg table with df, in a single commit.

    Every other day is left alone, so a rerun gives the same result and never duplicates.
    """
    table = catalog.load_table(name)
    schema = table.schema().as_arrow()
    data = pa.Table.from_pandas(df[schema.names], schema=schema, preserve_index=False)
    if data.num_rows:
        table.overwrite(data, overwrite_filter=day)
    else:
        table.delete(delete_filter=day)
    return data.num_rows

# COMMAND ----------

SOURCE = "landing.transactions"
TARGET = "landing.txn_deduped"

src = read_day(SOURCE)
deduped = (
    src.sort_values(["txn_ref", "created_ts", "txn_id"])
    .drop_duplicates(subset="txn_ref", keep="first")
)
rows_out = replace_day(TARGET, deduped)

# COMMAND ----------

out = read_day(TARGET)
assert len(out) == out["txn_ref"].nunique(), "Duplicates remain after dedupe"
summary = {"booking_date": booking_date, "rows_in": len(src), "rows_out": len(out),
           "duplicates_removed": len(src) - len(out)}
print(summary)
dbutils.notebook.exit(json.dumps(summary))
