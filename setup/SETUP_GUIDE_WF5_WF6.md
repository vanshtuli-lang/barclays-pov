# Workflows 5 & 6 setup guide

Both are demo DAGs. They reuse `aws_default` and `oracle_default`; workflow 6 needs one new connection, `sftp_default`.

---

## Workflow 5: Wait for the data, then run (`dags/wait_for_s3_and_oracle.py`)

Starts when workflow 1 updates the `pov_accounts` asset (or trigger it manually). Two sensors wait in parallel;
`log_arrivals` runs only when both pass. "Today" = the run's date in **UTC**.

### Setup (one time)
1. **Athena:** run the `CREATE TABLE` in `setup/aws/04_athena_wf5_inbound.sql` (creates `landing.wf5_inbound`, empty).
2. **Oracle:** run the `CREATE TABLE` in `setup/oracle/06_create_batch_control.sql` (creates `POV_BATCH_CONTROL`).

The existing `astro-barclays-pov` IAM policy already covers `iceberg/landing/*`, so no AWS changes are needed.

### Demo
| Show | Do |
|---|---|
| Both sensors waiting, no worker slot used | Trigger the DAG. `s3_iceberg_sensor` shows **deferred**, `ora_batch_sensor` shows **up_for_reschedule** |
| Oracle batch running, still waiting | Oracle: demo step A (insert a `RUNNING` row) |
| Iceberg data arrives | Athena: the `INSERT` (sensor passes within a minute) |
| Gate opens | Oracle: demo step B (set `COMPLETE`). `all_ready` → `log_arrivals` runs |
| What arrived | `log_arrivals` log: S3 file + size, Oracle `BATCH_ID`, wait time |
| Time-out = skipped, not failed | Don't do one of the steps. After 60 min the sensor is **skipped**, and so is everything after it |

To change the behaviour, edit `POKE_EVERY` / `GIVE_UP_AFTER` at the top of the DAG.

**Reset to demo again:** Oracle "reset today" block; Athena `DROP TABLE` then the `CREATE TABLE` again.

---

## Workflow 6: Any file format, from SFTP (`dags/sftp_any_file_format.py`)

### Setup (one time)
1. **SFTP server** reachable from the Astro deployment, with a user that can read `/upload/inbound` and write
   `/upload/outbound` (the DAG creates `outbound` if it's missing). If your server's folders differ, change
   `INBOUND` / `OUTBOUND` at the top of the DAG.
2. **Airflow connection** `sftp_default`: Astro → Deployment → **Environment → Environment Variables**, add
   `AIRFLOW_CONN_SFTP_DEFAULT` (mark it **Secret**). Locally, put the same value on one line in `.env`.
   ```json
   {"conn_type": "sftp", "host": "<HOST>", "port": 22, "login": "<USER>", "password": "<PASSWORD>",
    "extra": {"no_host_key_check": true}}
   ```
   With a private key instead of a password: drop `password` and add `"private_key": "<key, line breaks as \n>"`
   (plus `"private_key_passphrase"` if it has one) to `extra`.
3. **Deploy:** `requirements.txt` gained `apache-airflow-providers-sftp`, so it's a full image build.

### Demo
1. Upload the 4 files from `setup/sftp/sample_files/` to `/upload/inbound`:
   - `partner_transactions_20261208.csv`: 50 transactions
   - `partner_fx_rates_20261208.tsv`: 28 FX rates
   - `partner_customers_20261208.json`: 12 customers
   - `partner_notes_20261208.dat`: unknown type, gets logged and skipped
2. Trigger `sftp_any_file_format`:
   - `output_format = all` → 4 files × 5 formats = 20 `convert` tasks (the 5 for the `.dat` file are skipped)
   - `output_format = xml` (say) → 4 `convert` tasks
3. Results in `/upload/outbound`: `<file>.csv/.tsv/.parquet/.txt/.xml` and `summary_<run>.csv`.
   Each `convert` task is labelled `<file> -> <format>` in the grid.

Files stay in `/upload/inbound` after a run, so the next run starts straight away. Remove them to demo the sensor waiting.
