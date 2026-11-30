# Workflow 2: Oracle TRANSACTIONS → Iceberg → Databricks → Snowflake setup guide

DAG: `dags/transactions_oracle_to_snowflake.py`.

**Workflow 2 reuses workflow 1's infrastructure.** Same Airflow connections, same S3 bucket and prefix
(`s3://barclays-pov-lake-vansh/iceberg/landing/`), same Glue database (`landing`, region `us-east-2`), same IAM
role (`astro-barclays-pov`), same Snowflake user, role and schema (`SANDBOX.VANSHTULI`). Only the tables are new.
The one new piece is Databricks, used as compute only.

| What | Where | Name |
|---|---|---|
| Source | Oracle | `POV_TRANSACTIONS` |
| Working store | Iceberg, Glue database `landing` | `transactions` → `txn_deduped` → `txn_masked` → `txn_gbp` → `txn_enriched` → `txn_curated` |
| Reference data | Iceberg, Glue database `landing` | `fx_rates`, `customer_dim` |
| Staging file | S3 | `s3://barclays-pov-lake-vansh/iceberg/landing/_staging/transactions/…` |
| Compute | Databricks serverless jobs | `wf2_t1_dedupe` … `wf2_t5_flag_large_txn` |
| Destination | Snowflake | `SANDBOX.VANSHTULI.POV_TRANSACTIONS` (via `POV_TRANSACTIONS_STG`) |

### How Databricks reaches the data
Databricks never receives data from Airflow. For each step Airflow sends one API call: "run job `wf2_tN_…` for
`booking_date`, with these temporary AWS credentials". The credentials are short-lived (about 1 hour) and come
from Airflow's own IAM role (`astro-barclays-pov`), fetched fresh for every step. The notebook uses them with
`pyiceberg` to read the previous Iceberg table from S3 and write the next one. So Databricks needs no instance
profile, no stored AWS keys and no admin setup.

*Production note:* the credentials are visible in each Databricks run's parameters. In production, give
Databricks its own S3 access (Unity Catalog external location or an instance profile) and drop the three
`aws_*` parameters; nothing else in the DAG changes.

---

## 1. Oracle ✅
`setup/oracle/04_create_transactions.sql` + `05_seed_transactions.sql` (run blocks with Cmd+Enter in DBeaver).

## 2. AWS ✅
1. **Athena** (engine v3): run `setup/aws/02_athena_create_transactions_tables.sql` one statement at a time
   (8 `CREATE TABLE`, 2 `INSERT`). Check: `landing.fx_rates` = 2,285 rows, `landing.customer_dim` = 1,000 rows.
2. **IAM role `astro-barclays-pov`:** replace its inline policy with `setup/aws/iam_policy_airflow_pov.json`
   (now covers all of `iceberg/landing/*`). Nothing else: no instance profile, no trust-policy change.

## 3. Databricks (serverless) ✅
Workspace: `https://dbc-3a3a98e9-a478.cloud.databricks.com`
1. **Workspace → Home → `barclays_pov_wf2`:** import the 5 files from `setup/databricks/notebooks/`.
   Each notebook installs `pyiceberg` itself, so no cluster or libraries are needed.
2. **Jobs & Pipelines → Create → Job**, one per notebook. Names must be exact (the DAG finds jobs by name):

   | Job | Notebook |
   |---|---|
   | `wf2_t1_dedupe` | `t1_dedupe` |
   | `wf2_t2_mask_pii` | `t2_mask_pii` |
   | `wf2_t3_fx_to_gbp` | `t3_fx_to_gbp` |
   | `wf2_t4_enrich_customer` | `t4_enrich_customer` |
   | `wf2_t5_flag_large_txn` | `t5_flag_large_txn` |

   Each job: Notebook task, Compute **Serverless**, no schedule, and 4 **job parameters** with empty values:
   `booking_date`, `aws_access_key_id`, `aws_secret_access_key`, `aws_session_token`.
3. **Settings → Developer → Access tokens:** generate a token for Airflow.

## 4. Airflow connection ✅
Astro → Environment → Connections → `databricks_default` (type Databricks), linked to the Deployment:
host `https://dbc-3a3a98e9-a478.cloud.databricks.com`, token from step 3.
The other three connections (`oracle_default`, `aws_default`, `snowflake_default`) are workflow 1's, unchanged.

## 5. Snowflake ✅
Run `setup/snowflake/02_wf2_transactions.sql` as VANSHTULI. It creates `POV_TRANSACTIONS_STG` and `POV_TRANSACTIONS`.

## 6. Deploy & run
```bash
git add -A && git commit -m "Workflow 2: transactions Oracle -> Iceberg -> Databricks -> Snowflake"
git push -u origin feature/adding_workflow-2     # open a PR, merge to main
```
`requirements.txt` changed (Databricks provider), so GitHub Actions does a full image deploy. Then unpause
`transactions_oracle_to_snowflake` and trigger it. A manual run processes **yesterday**.

Expected `recon_counts` log:
`Oracle 2044 rows / 2004 distinct transactions (40 double-recorded), Snowflake 2004 rows`.
Each Databricks step's summary (rows in/out, duplicates removed, flagged count) is in its Databricks run output;
the link is in the Airflow task log.

### Demo scenarios
| Show | How |
|---|---|
| Dedupe | The `recon_counts` log above, or `t1_dedupe`'s run output |
| PII never reaches Snowflake | `SELECT ACCOUNT_NUMBER_MASKED, CUSTOMER_NAME FROM POV_TRANSACTIONS LIMIT 5` → `****1234`, `[REDACTED]` |
| FX before flag | `SELECT TXN_REF, CURRENCY, AMOUNT, AMOUNT_GBP, LARGE_TXN_FLAG FROM POV_TRANSACTIONS WHERE TXN_REF LIKE '%EDGE%'`: USD 12,000 is **not** flagged, EUR 12,500 is |
| Reconciliation fails | After a successful run, insert a late row for that day in Oracle → clear `recon_counts` → it fails |
| Missing FX rate | In Athena, `DELETE FROM landing.fx_rates WHERE rate_date = DATE '<day>' AND currency = 'USD'` → `t3_fx_to_gbp` fails (re-insert to fix) |
| Rerun = no duplicates | Clear the whole run → Snowflake count for the day stays the same |

## Known limits (fine for a POV)
- Each notebook installs `pyiceberg` at start (adds ~20–30 s per step). For speed, add it to the job's serverless
  environment instead.
- Dedupe only works within a booking day.
- The Databricks steps work in pandas, sized for demo volumes (thousands of rows a day), not production volumes.
- Temporary AWS credentials are visible in Databricks run parameters (see the production note above).
