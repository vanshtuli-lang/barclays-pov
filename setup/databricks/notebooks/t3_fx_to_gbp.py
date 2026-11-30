# Databricks notebook source
# MAGIC %md
# MAGIC ### t3_fx_to_gbp: convert every amount to GBP with that day's rate
# MAGIC `barclays_pov.txn_masked` + `barclays_pov.fx_rates` -> `barclays_pov.txn_gbp`, one `booking_date` per run.
# MAGIC
# MAGIC `amount_gbp = round(amount * gbp_per_unit, 2)` using the rate for `booking_date`.
# MAGIC If a currency has no rate for that day the job fails instead of guessing.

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

rates = (
    spark.table(f"{SCHEMA}.fx_rates")
    .where(F.col("rate_date") == F.lit(booking_date).cast("date"))
    .select("currency", F.col("gbp_per_unit").alias("fx_rate"))
)
converted = spark.table(f"{SCHEMA}.txn_masked").where(day).join(rates, "currency", "left")

missing = sorted(r["currency"] for r in converted.where("fx_rate IS NULL").select("currency").distinct().collect())
if missing:
    raise ValueError(f"No FX rate in {SCHEMA}.fx_rates for {booking_date}: {missing}")

converted = converted.withColumn("amount_gbp", F.round(F.col("amount") * F.col("fx_rate"), 2))
out = replace_day(converted, f"{SCHEMA}.txn_gbp")

# COMMAND ----------

summary = {"booking_date": booking_date, "rows_out": out.count(),
           "by_currency": {r["currency"]: r["count"] for r in out.groupBy("currency").count().collect()}}
print(summary)
dbutils.notebook.exit(json.dumps(summary))
