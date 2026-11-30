# Databricks notebook source
# MAGIC %md
# MAGIC ### t2_mask_pii: mask account numbers, hide names
# MAGIC `barclays_pov.txn_deduped` -> `barclays_pov.txn_masked`, one `booking_date` per run.
# MAGIC
# MAGIC * `account_number` 40012345 -> `account_number_masked` ****2345 (the raw column is not carried forward)
# MAGIC * `customer_name`, `counterparty_name` -> `[REDACTED]`
# MAGIC
# MAGIC All later steps read from this table, so none of them can see the raw values.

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

REDACTED = F.lit("[REDACTED]")
masked = (
    spark.table(f"{SCHEMA}.txn_deduped")
    .where(day)
    .withColumn("account_number_masked", F.concat(F.lit("****"), F.substring("account_number", -4, 4)))
    .withColumn("customer_name", REDACTED)
    .withColumn("counterparty_name", F.when(F.col("counterparty_name").isNotNull(), REDACTED))
    .drop("account_number")  # the raw account number goes no further
)
out = replace_day(masked, f"{SCHEMA}.txn_masked")

# COMMAND ----------

leaks = out.where(~F.col("account_number_masked").rlike(r"^\*{4}\d{4}$") | (F.col("customer_name") != "[REDACTED]")).count()
assert leaks == 0, f"{leaks} rows are not masked"
summary = {"booking_date": booking_date, "rows_out": out.count()}
print(summary)
dbutils.notebook.exit(json.dumps(summary))
