# Workflow 2: Oracle TRANSACTIONS → Iceberg → Databricks → Snowflake setup guide

DAG: `dags/transactions_oracle_to_snowflake.py`.

**Workflow 2 reuses workflow 1's infrastructure.** Same Airflow connections, same S3 bucket and prefix
(`s3://barclays-pov-lake-vansh/iceberg/landing/`), same Glue database (`landing`, region `us-east-2`), same IAM
role (`astro-barclays-pov`), same Snowflake user, role and schema (`SANDBOX.VANSHTULI`). Only the tables are new.
The one new piece is Databricks, which runs the 5 transformation steps.

| What | Where | Name |
|---|---|---|
| Source | Oracle | `POV_TRANSACTIONS` |
| Raw input / final output | Iceberg, Glue database `landing` | `transactions` (from Oracle), `txn_curated` (from Databricks) |
| Staging file | S3 | `s3://barclays-pov-lake-vansh/iceberg/landing/_staging/transactions/…` |
| Hand-off | Databricks volume | `/Volumes/workspace/barclays_pov/handoff/{transactions,curated}/<day>.parquet` |
| Transformations | Databricks serverless jobs, Delta tables in `workspace.barclays_pov` | `txn_deduped` → `txn_masked` → `txn_gbp` → `txn_enriched` → `txn_curated` |
| Reference data | Databricks `workspace.barclays_pov` | `fx_rates`, `customer_dim` |
| Destination | Snowflake | `SANDBOX.VANSHTULI.POV_TRANSACTIONS` (via `POV_TRANSACTIONS_STG`) |

### How data moves between Airflow and Databricks
Databricks serverless can't read or write the S3 bucket (it blocks direct storage access from notebook code), so
the data is handed over instead, twice per run, through a Unity Catalog **volume**:
1. `s3_land` writes the day to Iceberg `landing.transactions` **and** uploads the same day as one Parquet file to
   `handoff/transactions/<day>.parquet`.
2. `t1`–`t5` run inside Databricks on Delta tables. `t5` exports its result to `handoff/curated/<day>.parquet`.
3. `sf_load` downloads that file, writes it to Iceberg `landing.txn_curated` and loads Snowflake.

Airflow uses only the `databricks_default` token (Databricks Files API + Jobs API). No AWS credentials go to
Databricks, and no network policy is needed.

*Production note:* at real volumes, give Databricks direct access to the bucket through a Unity Catalog external
location, so it reads and writes Iceberg in place instead of receiving files from Airflow.

---

## 1. Oracle ✅
`setup/oracle/04_create_transactions.sql` + `05_seed_transactions.sql` (run blocks with Cmd+Enter in DBeaver).

## 2. AWS ✅
1. **Athena** (engine v3): `setup/aws/02_athena_create_transactions_tables.sql`. Workflow 2 now uses only
   `landing.transactions` and `landing.txn_curated` from it; the other Glue tables are unused and can be dropped.
2. **IAM role `astro-barclays-pov`:** replace its inline policy with `setup/aws/iam_policy_airflow_pov.json`
   (now covers all of `iceberg/landing/*`). Nothing else: no instance profile, no trust-policy change.

## 3. Databricks (serverless)
Workspace: `https://dbc-3a3a98e9-a478.cloud.databricks.com`
1. **SQL editor:** run `setup/databricks/00_setup.sql` with **Run all**. It creates schema `workspace.barclays_pov`,
   volume `handoff`, the 5 step tables, and seeds `fx_rates` (2,285 rows) and `customer_dim` (1,000 rows).
2. **Workspace → Home → `barclays_pov_wf2`:** import the 5 files from `setup/databricks/notebooks/`
   (delete older copies first). Plain Spark, no extra libraries.
3. **Jobs & Pipelines:** one job per notebook. Names must be exact (the DAG finds jobs by name):

   | Job | Notebook |
   |---|---|
   | `wf2_t1_dedupe` | `t1_dedupe` |
   | `wf2_t2_mask_pii` | `t2_mask_pii` |
   | `wf2_t3_fx_to_gbp` | `t3_fx_to_gbp` |
   | `wf2_t4_enrich_customer` | `t4_enrich_customer` |
   | `wf2_t5_flag_large_txn` | `t5_flag_large_txn` |

   Each job: Notebook task, Compute **Serverless**, no schedule, one **job parameter** `booking_date` (empty value).
4. **Settings → Developer → Access tokens:** generate a token for Airflow. The token's user needs write access to
   the `handoff` volume (the workspace owner has it by default).

## 4. Airflow connection ✅
Astro → Environment → Connections → `databricks_default` (type Databricks), linked to the Deployment:
host `https://dbc-3a3a98e9-a478.cloud.databricks.com`, token from step 3.
The other three connections (`oracle_default`, `aws_default`, `snowflake_default`) are workflow 1's, unchanged.

## 5. Snowflake ✅
Run `setup/snowflake/02_wf2_transactions.sql` as VANSHTULI. It creates `POV_TRANSACTIONS_STG` and `POV_TRANSACTIONS`.

## 6. Deploy & run
```bash
git add -A && git commit -m "Workflow 2: transactions Oracle -> Iceberg -> Databricks -> Snowflake"
git push -u origin <your-branch>     # open a PR, merge to main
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
| Missing FX rate | In Databricks, `DELETE FROM workspace.barclays_pov.fx_rates WHERE rate_date = DATE'<day>' AND currency = 'USD'` → `t3_fx_to_gbp` fails (re-run `00_setup.sql` to fix) |
| Rerun = no duplicates | Clear the whole run → Snowflake count for the day stays the same |

## Known limits (fine for a POV)
- Airflow moves each day into and out of Databricks as a file. Fine at thousands of rows a day; at production
  volumes Databricks should read and write Iceberg directly (see the production note above).
- Dedupe only works within a booking day.
