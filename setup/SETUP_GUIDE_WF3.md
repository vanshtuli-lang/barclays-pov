# Workflow 3: Benchmark (Databricks vs Airflow native) setup guide

DAG: `dags/benchmark_databricks_vs_airflow.py`. Demo only, results are printed in the `compare` log and saved nowhere.
Reuses workflow 1/2's connections (`aws_default`, `databricks_default`), bucket, Glue database and Databricks volume.

## 1. Seed the data (AWS Athena)
Run `setup/aws/03_athena_seed_benchmark_tables.sql` in Athena (engine v3), one statement at a time.
Creates `landing.bench_txn_100k`, `bench_txn_500k`, `bench_txn_1m`, `bench_txn_5m` (Iceberg, ~1% duplicate rows).
Columns: `txn_id`, `account_id`, `txn_date`, `amount`.

## 2. Databricks
1. Import `setup/databricks/notebooks/wf3_benchmark.py` into Workspace → Home → `barclays_pov_wf2` (same folder as WF2).
2. Create job **`wf3_benchmark`**: Notebook task → `wf3_benchmark`, Compute **Serverless**, no schedule,
   two job parameters `dataset` and `run_tag` (empty values).

The volume `workspace.barclays_pov.handoff` already exists from WF2; the DAG writes to `handoff/benchmark/`.

## 3. Deploy & run
`requirements.txt` gained `polars`, so the deploy is a full image build.
Trigger `benchmark_databricks_vs_airflow` with **Trigger w/ config**: choose `dataset` (100k / 500k / 1m / 5m).
Run it 3× per dataset for the benchmark.

Example `compare` log:
```
Benchmark: dataset=1m  outputs identical: True
                          databricks  airflow_native
rows_in                      1000000         1000000
rows_out                      ...             ...
cold_seconds                  ...             ...   <- first run on fresh compute (real-world)
seconds                       ...             ...   <- warmed-up run (the work itself)
rows_per_sec                  ...             ...
est_cost_usd                  ...             ...   <- cold_seconds x the $/hour params (placeholders)
```

## Notes
- The upload to the Databricks volume (`dbx_handoff`) isn't timed: serverless can't read our S3 bucket directly.
- `dbx_usd_per_hour` / `worker_usd_per_hour` are trigger params with placeholder values. Set real rates for a real comparison.
- The notebook and `native_run` implement the same 4 steps. Change both together.
