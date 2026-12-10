"""
### Workflow 4: Benchmark, dbt vs Airflow native data quality

Run on demand. Pick the dataset when triggering: `100k`, `500k`, `1m` or `5m` rows of the Snowflake table `DQ_TXN`
(views `DQ_TXN_<dataset>`). The table was seeded with known errors that grow with the data: 1 per check
in every 4,000 rows (`setup/snowflake/03_wf4_dq_benchmark.sql`). Both tools try to find them, **in parallel**:

| Step | Check | Errors in the data (100k / 500k / 1m / 5m) |
|---|---|---|
| 1. Missing values | `account_id`, `txn_date`, `amount`, `currency` are never null | 25 / 125 / 250 / 1,250 |
| 2. Duplicate IDs | `txn_id` is unique | same |
| 3. Orphan records | every `account_id` exists in `DQ_ACCOUNTS` | same |
| 4. Valid ranges | `amount` 0.01 to 10,000, `txn_date` in Nov 2026 | same |

- `dbt_tests`: Path A, `dbt test` per step, run by Cosmos (dbt project in `dags/dbt/dq_benchmark`)
- `airflow_checks`: Path B, `SQLColumnCheckOperator` per step
- `compare`: logs errors found per tool, Snowflake time and estimated credits. Saved nowhere.

Setup: `setup/SETUP_GUIDE_WF4.md`.
"""

import json
from pathlib import Path

import pendulum
from airflow.providers.common.sql.operators.sql import SQLColumnCheckOperator
from airflow.providers.snowflake.hooks.snowflake import SnowflakeHook
from airflow.sdk import Param, TaskGroup, chain, dag, task
from cosmos import ProfileConfig
from cosmos.operators.local import DbtTestLocalOperator
from cosmos.profiles import SnowflakeEncryptedPrivateKeyPemProfileMapping

SNOWFLAKE_CONN_ID = "snowflake_default"

# The view both tools check, e.g. DQ_TXN_1M, picked by the `dataset` param at trigger time.
TABLE = "DQ_TXN_{{ params.dataset | upper }}"

# The 4 checks, in order: one task per check in each path. For dbt each is also a tag on its tests.
STEPS = ["missing_values", "duplicate_ids", "orphan_records", "valid_ranges"]

# How many errors are in the data: the seed puts 1 error per check in every 4,000 rows.
ROWS = {"100k": 100_000, "500k": 500_000, "1m": 1_000_000, "5m": 5_000_000}
ROWS_PER_ERROR = 4000

# Step 4's limits. Keep in step with dags/dbt/dq_benchmark/tests/valid_ranges.sql.
IN_RANGE = "AMOUNT BETWEEN 0.01 AND 10000 AND TXN_DATE BETWEEN '2026-11-01' AND '2026-11-30'"

# Each tool's Snowflake queries carry a label (QUERY_TAG), so `compare` can find them in the query history.
DBT_TAG = "wf4_dbt"
AIRFLOW_TAG = "wf4_airflow"
CREDITS_PER_HOUR = 1  # X-Small warehouse. Small = 2, Medium = 4, Large = 8.

# dbt is installed in its own virtualenv by the Dockerfile. Cosmos writes dbt's Snowflake profile
# from the Airflow connection, so dbt has no credentials of its own.
DBT_PROJECT = Path(__file__).parent / "dbt" / "dq_benchmark"
DBT_EXECUTABLE = "/usr/local/airflow/dbt_venv/bin/dbt"


class SnowflakeKeyPairProfile(SnowflakeEncryptedPrivateKeyPemProfileMapping):
    """Cosmos' key-pair mapping, with the key passphrase made optional.

    The passphrase comes from the connection's password field. If that is empty the key is
    unencrypted, so dbt gets the private key alone (the same way SnowflakeHook logs in).
    """

    required_fields = [f for f in SnowflakeEncryptedPrivateKeyPemProfileMapping.required_fields
                       if f != "private_key_passphrase"]

    @property
    def secret_fields(self):
        return ["private_key", "private_key_passphrase"] if self.conn.password else ["private_key"]

    @property
    def profile(self):
        profile = super().profile
        if not self.conn.password:
            profile.pop("private_key_passphrase", None)
        return profile


DBT_PROFILE = ProfileConfig(
    profile_name="dq_benchmark",
    target_name="bench",
    profile_mapping=SnowflakeKeyPairProfile(
        conn_id=SNOWFLAKE_CONN_ID,
        profile_args={"query_tag": DBT_TAG, "threads": 4},
    ),
)


def dbt_found_to_xcom(project_dir: str, context, **_) -> None:
    """Cosmos calls this after each `dbt test`: push failing rows per test to XCom for `compare`.

    dbt writes every test's result to target/run_results.json; `failures` is how many rows it flagged.
    """
    results = json.loads((Path(project_dir) / "target" / "run_results.json").read_text())["results"]
    context["ti"].xcom_push(key="found", value={r["unique_id"].split(".")[2]: r["failures"] or 0 for r in results})


class CountingColumnCheck(SQLColumnCheckOperator):
    """The standard SQLColumnCheckOperator, set to report instead of fail, returning what it found.

    Out of the box a failed check fails the task (right for production). Here we want every check
    to run and count its errors, the same as dbt's `severity: warn`.
    """

    def _raise_exception(self, exception_string: str) -> None:
        self.log.warning(exception_string)

    def execute(self, context) -> dict:
        super().execute(context)
        # e.g. {"AMOUNT.null_check": 7, "CURRENCY.null_check": 6, ...}: bad rows per check
        return {f"{col}.{check}": int(v["result"] or 0) for col, checks in self.column_mapping.items() for check, v in checks.items()}


@dag(
    schedule=None,
    start_date=pendulum.datetime(2026, 11, 1, tz="Europe/London"),
    catchup=False,
    max_active_runs=1,  # one run at a time, so compare only sees this run's queries
    default_args={"retries": 2},
    params={"dataset": Param("100k", enum=["100k", "500k", "1m", "5m"], description="How many rows to check")},
    doc_md=__doc__,
    tags=["barclays-pov", "benchmark", "data-quality", "dbt", "snowflake"],
)
def dq_benchmark_dbt_vs_airflow():

    # ---------- Path A: dbt tests, run by Cosmos ----------
    # One `dbt test --select tag:<step>` per step. Tests: dags/dbt/dq_benchmark/models/sources.yml
    # and tests/valid_ranges.sql. `vars` tells dbt which DQ_TXN_<dataset> view to test.
    with TaskGroup("dbt_tests") as dbt_tests:
        chain(*[
            DbtTestLocalOperator(
                task_id=step,
                project_dir=DBT_PROJECT,
                profile_config=DBT_PROFILE,
                dbt_executable_path=DBT_EXECUTABLE,
                select=[f"tag:{step}"],
                vars={"dataset": "{{ params.dataset }}"},
                install_deps=False,
                callback=dbt_found_to_xcom,
            )
            for step in STEPS
        ])  # fmt: skip

    # ---------- Path B: Airflow native SQL checks ----------
    # Each check's rule is "equal_to: 0" (zero bad rows); its result is how many bad rows there are.
    # partition_clause narrows a check to the offending rows, and counting their txn_ids counts them.
    tagged = {"conn_id": SNOWFLAKE_CONN_ID, "table": TABLE, "hook_params": {"session_parameters": {"QUERY_TAG": AIRFLOW_TAG}}}

    with TaskGroup("airflow_checks") as airflow_checks:
        chain(
            CountingColumnCheck(
                task_id="missing_values",
                column_mapping={col: {"null_check": {"equal_to": 0}} for col in ["ACCOUNT_ID", "TXN_DATE", "AMOUNT", "CURRENCY"]},
                **tagged,
            ),
            CountingColumnCheck(
                task_id="duplicate_ids",  # rows minus distinct txn_ids = extra copies
                column_mapping={"TXN_ID": {"unique_check": {"equal_to": 0}}},
                **tagged,
            ),
            CountingColumnCheck(
                task_id="orphan_records",
                partition_clause="ACCOUNT_ID NOT IN (SELECT ACCOUNT_ID FROM DQ_ACCOUNTS)",
                column_mapping={"TXN_ID": {"distinct_check": {"equal_to": 0}}},
                **tagged,
            ),
            CountingColumnCheck(
                task_id="valid_ranges",
                partition_clause=f"NOT ({IN_RANGE})",
                column_mapping={"TXN_ID": {"distinct_check": {"equal_to": 0}}},
                **tagged,
            ),
        )

    # ---------- Both paths meet here ----------

    @task
    def compare(params, dag_run, ti) -> None:
        """Log what each tool found, and its time and cost from Snowflake's own query history."""
        found = {
            "dbt": [sum(ti.xcom_pull(task_ids=f"dbt_tests.{s}", key="found").values()) for s in STEPS],
            "airflow_native": [sum(ti.xcom_pull(task_ids=f"airflow_checks.{s}").values()) for s in STEPS],
        }

        # All of this run's queries per tool:
        #   runtime_seconds   = first query start to last query end (includes the tool's overhead between queries)
        #   warehouse_seconds = time the warehouse spent executing them (what credits are billed on)
        usage = {
            tag: (n, runtime, warehouse)
            for tag, n, runtime, warehouse in SnowflakeHook(snowflake_conn_id=SNOWFLAKE_CONN_ID).get_records(f"""
                SELECT QUERY_TAG, COUNT(*),
                       DATEDIFF('millisecond', MIN(START_TIME), MAX(END_TIME)) / 1000,
                       SUM(EXECUTION_TIME) / 1000
                  FROM TABLE(INFORMATION_SCHEMA.QUERY_HISTORY(
                             END_TIME_RANGE_START => '{dag_run.start_date.isoformat()}'::TIMESTAMP_LTZ,
                             RESULT_LIMIT => 10000))
                 WHERE QUERY_TAG IN ('{DBT_TAG}', '{AIRFLOW_TAG}')
                 GROUP BY QUERY_TAG""")
        }  # fmt: skip

        expected = ROWS[params["dataset"]] // ROWS_PER_ERROR * len(STEPS)  # e.g. 1m: 250 per check, 1,000 in total
        report = {}
        for tool, tag in [("dbt", DBT_TAG), ("airflow_native", AIRFLOW_TAG)]:
            queries, runtime, warehouse = usage.get(tag, (0, 0, 0))
            report[tool] = [*found[tool], f"{sum(found[tool]):,} / {expected:,}", queries,
                            round(float(runtime), 2), round(float(warehouse), 2),
                            round(float(warehouse) / 3600 * CREDITS_PER_HOUR, 6)]  # fmt: skip

        labels = [*STEPS, "errors_found", "queries", "runtime_seconds", "warehouse_seconds", "est_credits"]
        lines = [f"DQ benchmark: dataset={params['dataset']}, {expected // len(STEPS):,} errors per check in the data",
                 f"{'':<20}{'dbt':>16}{'airflow_native':>16}"]
        lines += [f"{label:<20}{d!s:>16}{a!s:>16}" for label, d, a in zip(labels, report["dbt"], report["airflow_native"])]
        print("\n".join(lines))

    [dbt_tests, airflow_checks] >> compare()


dq_benchmark_dbt_vs_airflow()
