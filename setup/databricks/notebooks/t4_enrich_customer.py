# Databricks notebook source
# MAGIC %md
# MAGIC ### t4_enrich_customer: add customer segment and home branch
# MAGIC `landing.txn_gbp` + `landing.customer_dim` -> `landing.txn_enriched`, one `booking_date` per run.
# MAGIC
# MAGIC Accounts missing from `customer_dim` get `UNKNOWN` instead of being dropped, so row counts
# MAGIC still reconcile with Oracle.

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

SOURCE = "landing.txn_gbp"
CUSTOMERS = "landing.customer_dim"
TARGET = "landing.txn_enriched"

customers = (
    catalog.load_table(CUSTOMERS).scan().to_pandas()[["account_id", "customer_segment", "home_branch"]]
    .drop_duplicates(subset="account_id")
)
enriched = read_day(SOURCE).merge(customers, on="account_id", how="left")
enriched[["customer_segment", "home_branch"]] = enriched[["customer_segment", "home_branch"]].fillna("UNKNOWN")
rows_out = replace_day(TARGET, enriched)

# COMMAND ----------

out = read_day(TARGET)
summary = {"booking_date": booking_date, "rows_out": len(out),
           "unknown_customers": int((out["customer_segment"] == "UNKNOWN").sum())}
print(summary)
dbutils.notebook.exit(json.dumps(summary))
