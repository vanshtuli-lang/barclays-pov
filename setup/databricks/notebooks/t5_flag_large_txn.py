# Databricks notebook source
# MAGIC %md
# MAGIC ### t5_flag_large_txn: flag transactions over GBP 10,000 for compliance review
# MAGIC `barclays_pov.txn_enriched` -> `barclays_pov.txn_curated`, one `booking_date` per run.
# MAGIC Also exports the day to `handoff/curated/<day>.parquet`, which Airflow's `sf_load` picks up.
# MAGIC
# MAGIC Uses `amount_gbp`, not the original amount: USD 12,000 is roughly GBP 9,480 and is not flagged.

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

LARGE_TXN_THRESHOLD_GBP = 10000
flagged = (
    spark.table(f"{SCHEMA}.txn_enriched")
    .where(day)
    .withColumn("large_txn_flag", F.col("amount_gbp") > F.lit(LARGE_TXN_THRESHOLD_GBP))
    .withColumn("_processed_at", F.current_timestamp())
)
out = replace_day(flagged, f"{SCHEMA}.txn_curated")

# Hand the result back to Airflow as one Parquet file in the volume.
export_dir = f"{HANDOFF}/curated"
os.makedirs(export_dir, exist_ok=True)
out.toPandas().to_parquet(f"{export_dir}/{booking_date}.parquet", index=False)

# COMMAND ----------

summary = {"booking_date": booking_date, "rows_out": out.count(),
           "flagged_for_review": out.where("large_txn_flag").count()}
print(summary)
dbutils.notebook.exit(json.dumps(summary))
