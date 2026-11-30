# Databricks notebook source
# MAGIC %md
# MAGIC ### t4_enrich_customer: add customer segment and home branch
# MAGIC `barclays_pov.txn_gbp` + `barclays_pov.customer_dim` -> `barclays_pov.txn_enriched`, one `booking_date` per run.
# MAGIC
# MAGIC Accounts missing from `customer_dim` get `UNKNOWN` instead of being dropped, so row counts
# MAGIC still reconcile with Oracle.

# COMMAND ----------

import json
import os

from pyspark.sql import Window
from pyspark.sql import functions as F

# booking_date is the one job parameter, sent by Airflow.
dbutils.widgets.text("booking_date", "")
booking_date = dbutils.widgets.get("booking_date")
assert booking_date, "Job parameter booking_date is required (YYYY-MM-DD)"

SCHEMA = "workspace.barclays_pov"                    # Unity Catalog schema (setup/databricks/00_setup.sql)
HANDOFF = "/Volumes/workspace/barclays_pov/handoff"  # files Airflow uploads / downloads
day = F.col("booking_date") == F.lit(booking_date).cast("date")


def replace_day(df, table: str):
    """Replace one booking_date in a Delta table with df, in one commit. Other days are untouched,
    so a rerun gives the same result and never duplicates. Columns are cast to the table's types."""
    target = spark.table(table).schema
    (
        df.select([F.col(f.name).cast(f.dataType).alias(f.name) for f in target])
        .write.mode("overwrite")
        .option("replaceWhere", f"booking_date = DATE'{booking_date}'")
        .saveAsTable(table)
    )
    return spark.table(table).where(day)

# COMMAND ----------

customers = (
    spark.table(f"{SCHEMA}.customer_dim")
    .select("account_id", "customer_segment", "home_branch")
    .dropDuplicates(["account_id"])
)
enriched = (
    spark.table(f"{SCHEMA}.txn_gbp")
    .where(day)
    .join(customers, "account_id", "left")
    .withColumn("customer_segment", F.coalesce("customer_segment", F.lit("UNKNOWN")))
    .withColumn("home_branch", F.coalesce("home_branch", F.lit("UNKNOWN")))
)
out = replace_day(enriched, f"{SCHEMA}.txn_enriched")

# COMMAND ----------

summary = {"booking_date": booking_date, "rows_out": out.count(),
           "unknown_customers": out.where("customer_segment = 'UNKNOWN'").count()}
print(summary)
dbutils.notebook.exit(json.dumps(summary))
