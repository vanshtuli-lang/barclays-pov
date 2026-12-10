# Workflow 4: Benchmark (dbt vs Airflow native data quality) setup guide

DAG: `dags/dq_benchmark_dbt_vs_airflow.py`. Uses only `snowflake_default`; no new connections, no AWS.

One Snowflake table, `DQ_TXN` (5M rows), is seeded **once** with known errors that **grow with the data**:
1 per check in every 4,000 rows.
Each run checks 100K, 500K, 1M or 5M rows of it with dbt and with Airflow's SQL check operators in parallel,
and logs what each tool found, how long it took and what it cost. Results are logged only, saved nowhere.

---

## 1. Seed the data (Snowflake, one time)
Run `setup/snowflake/03_wf4_dq_benchmark.sql` in Snowsight, top to bottom (under a minute on X-Small). It creates:

| Object | What |
|---|---|
| `DQ_ACCOUNTS` | 10,000 real accounts (for the orphan check) |
| `DQ_TXN` | 5,001,250 transactions with the errors |
| `DQ_TXN_100K` / `_500K` / `_1M` / `_5M` | Views on `DQ_TXN`: the first 100K / 500K / 1M / 5M txn_ids |

The last query in the file should show 25 / 125 / 250 / 1,250 in every error column.

### The errors in the data
Every block of 4,000 `txn_id`s has exactly 1 error per check, each at its own position in the block, so they never overlap:

| Check | Position (`MOD(txn_id, 4000)`) | Error |
|---|---|---|
| Missing values | 1 | one required column NULL (rotates `AMOUNT` / `CURRENCY` / `ACCOUNT_ID` / `TXN_DATE`) |
| Duplicate IDs | 101 | the row appears twice |
| Orphan records | 201 | `ACCOUNT_ID` 900,000+ (no such account) |
| Valid ranges | 301 | `AMOUNT` = -50, or `TXN_DATE` = 2030-01-01 (alternating) |

| dataset | rows | errors per check | errors in total |
|---|---|---|---|
| 100k | 100,025 | 25 | 100 |
| 500k | 500,125 | 125 | 500 |
| 1m | 1,000,250 | 250 | 1,000 |
| 5m | 5,001,250 | 1,250 | 5,000 |

## 2. dbt (nothing to install on your laptop)
dbt runs **inside the Airflow image**, through [Cosmos](https://astronomer.github.io/astronomer-cosmos/), the Astronomer
library that runs dbt commands as Airflow tasks. Everything is already in the repo:

| Piece | Where | What it does |
|---|---|---|
| dbt itself | `Dockerfile` | Installs `dbt-core` + `dbt-snowflake` 1.12 in their own virtualenv (`/usr/local/airflow/dbt_venv`), so dbt's packages can't clash with Airflow's |
| Cosmos | `requirements.txt` | `astronomer-cosmos` |
| dbt project | `dags/dbt/dq_benchmark/` | `dbt_project.yml`, the tests in `models/sources.yml` and `tests/valid_ranges.sql` |
| Credentials | none | Cosmos builds dbt's `profiles.yml` at run time from `snowflake_default` (same key-pair login) |

The project has **no models, only tests**. Each test has a tag (`missing_values`, `duplicate_ids`, `orphan_records`,
`valid_ranges`) and the DAG runs one `dbt test --select tag:<step>` per task. Tests are set to `severity: warn`, so
dbt reports how many rows failed instead of stopping. Each task's log shows the exact dbt command and dbt's output.

## 3. Deploy & run
`Dockerfile` and `requirements.txt` changed, so the deploy is a **full image build** (`astro deploy`).

Trigger `dq_benchmark_dbt_vs_airflow` with **Trigger w/ config** and pick `dataset`: 100k / 500k / 1m / 5m.
Run it 3× per dataset for the benchmark.

Example `compare` log:
```
DQ benchmark: dataset=1m, 250 errors per check in the data
                                 dbt  airflow_native
missing_values                   250             250
duplicate_ids                    250             250
orphan_records                   250             250
valid_ranges                     250             250
errors_found           1,000 / 1,000   1,000 / 1,000
queries                          ...             ...   <- Snowflake queries the tool ran
runtime_seconds                  ...             ...   <- first query start to last query end
warehouse_seconds                ...             ...   <- time the warehouse spent executing them
est_credits                      ...             ...   <- warehouse_seconds x CREDITS_PER_HOUR
```

## How time and cost are measured
- Each tool's Snowflake queries carry a **query tag** (`wf4_dbt` / `wf4_airflow`). `compare` reads them back
  from Snowflake's query history, so the numbers come from Snowflake, not from Airflow task durations.
- dbt's own housekeeping queries (checking which tables exist, and so on) count towards dbt. They're part of what dbt costs.
- **Credits are an estimate.** Snowflake bills the warehouse per second it runs (minimum 60 s), and both tools
  share it at the same time. `CREDITS_PER_HOUR` at the top of the DAG is 1 (X-Small); change it if your warehouse is bigger.
- The grid's **Gantt** view shows each path end to end, including dbt's start-up time in each task.

## Notes
- Both tools must run the same checks. Step 4's limits live in `tests/valid_ranges.sql` and in `IN_RANGE` in the DAG.
- Both tools report rather than fail, so every check runs and can be counted. In production you'd let a failed check stop the pipeline.
