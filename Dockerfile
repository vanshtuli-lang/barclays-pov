FROM astrocrpublic.azurecr.io/runtime:3.4-1

# Workflow 4: dbt in its own virtualenv, so its dependencies can't clash with Airflow's.
# Cosmos runs it from here (DBT_EXECUTABLE in dags/dq_benchmark_dbt_vs_airflow.py).
# Pinned to 1.12: without the pin pip picks a 1.13 beta on this Python version.
RUN python -m venv dbt_venv && \
    dbt_venv/bin/pip install --no-cache-dir "dbt-core>=1.12,<1.13" "dbt-snowflake>=1.12,<1.13"
