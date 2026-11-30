# Databricks notebook source
# MAGIC %md
# MAGIC ### t1_dedupe: remove double-recorded transactions
# MAGIC Reads the day Airflow uploaded (`handoff/transactions/<day>.parquet`) -> `barclays_pov.txn_deduped`.
# MAGIC
# MAGIC A double-recorded transaction has the same `txn_ref` but a new `txn_id`. We keep the first
# MAGIC one recorded (earliest `created_ts`, then lowest `txn_id`).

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

src = spark.read.parquet(f"{HANDOFF}/transactions/{booking_date}.parquet").where(day)
first_recorded = Window.partitionBy("txn_ref").orderBy(F.col("created_ts").asc(), F.col("txn_id").asc())
deduped = src.withColumn("_rn", F.row_number().over(first_recorded)).where("_rn = 1").drop("_rn")
out = replace_day(deduped, f"{SCHEMA}.txn_deduped")

# COMMAND ----------

stats = out.agg(F.count("*").alias("rows"), F.countDistinct("txn_ref").alias("refs")).first()
assert stats["rows"] == stats["refs"], "Duplicates remain after dedupe"
rows_in = src.count()
summary = {"booking_date": booking_date, "rows_in": rows_in, "rows_out": stats["rows"],
           "duplicates_removed": rows_in - stats["rows"]}
print(summary)
dbutils.notebook.exit(json.dumps(summary))
