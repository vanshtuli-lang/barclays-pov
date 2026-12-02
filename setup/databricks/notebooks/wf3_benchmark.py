# Databricks notebook source
# MAGIC %md
# MAGIC ### wf3_benchmark: the 4 benchmark steps in Spark
# MAGIC Reads `handoff/benchmark/<dataset>.parquet` (uploaded by Airflow), runs the 4 steps,
# MAGIC writes a small result JSON back to the volume for Airflow to compare. Nothing else is saved.
# MAGIC
# MAGIC Same logic as `run_native` in `dags/benchmark_databricks_vs_airflow.py`. Keep the two in sync.

# COMMAND ----------

import json
import time

from pyspark.sql import functions as F

dbutils.widgets.text("dataset", "")
dbutils.widgets.text("run_tag", "")
dataset = dbutils.widgets.get("dataset")
run_tag = dbutils.widgets.get("run_tag")
HANDOFF = "/Volumes/workspace/barclays_pov/handoff/benchmark"

# COMMAND ----------

start = time.time()

txns = spark.read.parquet(f"{HANDOFF}/{dataset}.parquet").withColumn("amount", F.col("amount").cast("double"))

# Step 1: remove duplicates (same txn_id)
deduped = txns.dropDuplicates(["txn_id"])

# Step 2: convert to GBP with that day's rate
fx = (
    deduped.select("txn_date").distinct()
    .withColumn("fx_rate", F.lit(0.78) + (F.dayofmonth("txn_date") % 5) * F.lit(0.005))
)
gbp = deduped.join(fx, "txn_date").withColumn("amount_gbp", F.round(F.col("amount") * F.col("fx_rate"), 2))

# Step 3: add customer details (segment per account)
customers = spark.range(1, 10001).select(
    F.col("id").alias("account_id"),
    F.element_at(F.array(*[F.lit(s) for s in ["RETAIL", "PREMIER", "BUSINESS", "PRIVATE"]]),
                 (F.col("id") % 4 + 1).cast("int")).alias("customer_segment"),
)
enriched = gbp.join(customers, "account_id", "left")

# Step 4: daily account balances
daily = enriched.groupBy("account_id", "customer_segment", "txn_date").agg(
    F.sum("amount_gbp").alias("daily_balance"), F.count("*").alias("txn_count")
)

# One action runs the whole plan; the checksum is what Airflow compares between engines.
check = daily.agg(F.count("*").alias("rows"), F.sum("txn_count").alias("txns"), F.sum("daily_balance").alias("total")).first()
seconds = time.time() - start

# COMMAND ----------

result = {
    "engine": "databricks",
    "dataset": dataset,
    "rows_in": txns.count(),
    "rows_out": check["rows"],
    "txns_after_dedupe": check["txns"],
    "total_gbp": round(check["total"], 2),
    "seconds": round(seconds, 2),
}
dbutils.fs.put(f"{HANDOFF}/result_{run_tag}.json", json.dumps(result), overwrite=True)
print(result)
dbutils.notebook.exit(json.dumps(result))
