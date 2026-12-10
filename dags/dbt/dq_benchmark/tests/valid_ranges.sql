-- Step 4. Valid ranges: amount between 0.01 and 10,000 and a date in November 2026.
-- A singular test: it passes when this query returns no rows; each row returned is one error.
-- Rows with a NULL amount or date aren't counted here (NOT of NULL is NULL): that's step 1's job.
-- Keep the limits in step with the Airflow check in dags/dq_benchmark_dbt_vs_airflow.py.

{{ config(tags=['valid_ranges']) }}

select *
  from {{ source('bench', 'dq_txn') }}
 where not (amount between 0.01 and 10000
            and txn_date between '2026-11-01' and '2026-11-30')
