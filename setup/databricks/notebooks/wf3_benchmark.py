# Databricks notebook source
# MAGIC %md
# MAGIC ### wf3_benchmark: the 4 benchmark steps in Spark
# MAGIC Reads `handoff/benchmark/<dataset>.parquet` (uploaded by Airflow), runs the 4 steps,
# MAGIC writes a small result JSON back to the volume for Airflow to compare. Nothing else is saved.
# MAGIC
# MAGIC The steps run **twice**: once cold (untimed warm-up: Spark session, Photon code generation,
# MAGIC file cache), then once warm (timed). Both times are reported, so nothing is hidden.
# MAGIC
# MAGIC Same logic as `native_run` in `dags/benchmark_databricks_vs_airflow.py`. Keep the two in sync.

# COMMAND ----------

import json
import time

from pyspark.sql import functions as F

dbutils.widgets.text("dataset", "")
dbutils.widgets.text("run_tag", "")
dataset = dbutils.widgets.get("dataset")
run_tag = dbutils.widgets.get("run_tag")
HANDOFF = "/Volumes/workspace/barclays_pov/handoff/benchmark"

# Default is 200 shuffle partitions, far too many for <= 1M rows: most of the time goes on
# scheduling near-empty tasks. 8 is plenty here; raise it for 100M+ rows.
spark.conf.set("spark.sql.shuffle.partitions", "8")

# COMMAND ----------


def run_pipeline():
    """The 4 steps. Returns the checksum row Airflow compares between engines."""
    txns = spark.read.parquet(f"{HANDOFF}/{dataset}.parquet").withColumn("amount", F.col("amount").cast("double"))

    # Step 1: remove duplicates (same txn_id)
    deduped = txns.dropDuplicates(["txn_id"])

    # Step 2: convert to GBP with that day's rate (tiny table, so broadcast it: no shuffle)
    fx = (
        deduped.select("txn_date").distinct()
        .withColumn("fx_rate", F.lit(0.78) + (F.dayofmonth("txn_date") % 5) * F.lit(0.005))
    )
    gbp = deduped.join(F.broadcast(fx), "txn_date").withColumn(
        "amount_gbp", F.round(F.col("amount") * F.col("fx_rate"), 2)
    )

    # Step 3: add customer details (10K rows, broadcast too)
    customers = spark.range(1, 10001).select(
        F.col("id").alias("account_id"),
        F.element_at(F.array(*[F.lit(s) for s in ["RETAIL", "PREMIER", "BUSINESS", "PRIVATE"]]),
                     (F.col("id") % 4 + 1).cast("int")).alias("customer_segment"),
    )
    enriched = gbp.join(F.broadcast(customers), "account_id", "left")

    # Step 4: daily account balances
    daily = enriched.groupBy("account_id", "customer_segment", "txn_date").agg(
        F.sum("amount_gbp").alias("daily_balance"), F.count("*").alias("txn_count")
    )

    # One action runs the whole plan.
    return daily.agg(
        F.count("*").alias("rows"), F.sum("txn_count").alias("txns"), F.sum("daily_balance").alias("total")
    ).first()


# Cold run: warms up the session, code generation and the disk cache. Timed separately, not hidden.
start = time.time()
run_pipeline()
cold_seconds = time.time() - start

# Warm run: the number used for the comparison.
start = time.time()
check = run_pipeline()
seconds = time.time() - start

# COMMAND ----------

result = {
    "engine": "databricks",
    "dataset": dataset,
    "rows_in": spark.read.parquet(f"{HANDOFF}/{dataset}.parquet").count(),
    "rows_out": check["rows"],
    "txns_after_dedupe": check["txns"],
    "total_gbp": round(check["total"], 2),
    "cold_seconds": round(cold_seconds, 2),
    "seconds": round(seconds, 2),
}
dbutils.fs.put(f"{HANDOFF}/result_{run_tag}.json", json.dumps(result), overwrite=True)
print(result)
dbutils.notebook.exit(json.dumps(result))
