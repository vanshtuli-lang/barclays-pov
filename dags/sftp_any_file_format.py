"""
### Workflow 6: Any file format, from SFTP

Daily (or manual). Waits for partner files (`partner_*`) on the SFTP server, works out what each one is,
then converts every file into the chosen output formats **in parallel**: one task per file × format.

| Task | Does |
|---|---|
| `wait_for_files` | SFTPSensor on `/upload/inbound`, pattern `partner_*` (reschedule mode, frees the worker between checks) |
| `list_files` | Lists the matching files |
| `detect_and_log` | One task per file: type (from the extension), size, rows, columns. Unknown types are logged |
| `convert` | One task per file × format. Writes `/upload/outbound/<file>.<ext>`. Unknown types are skipped, the rest still convert |
| `write_summary` | One row per file × format (type, rows, status), logged and written to `/upload/outbound/summary_<run>.csv` |

Inputs understood: CSV, TSV, JSON. Outputs: CSV, TSV, Parquet, fixed-width flat file, XML.
Trigger param `output_format`: leave it on `all` for all five, or pick one.
Setup and sample files: `setup/SETUP_GUIDE_WF5_WF6.md`, `setup/sftp/sample_files/`.
"""

from datetime import timedelta

import pendulum
from airflow.providers.sftp.sensors.sftp import SFTPSensor
from airflow.sdk import Param, dag, task

SFTP_CONN_ID = "sftp_default"
INBOUND = "/upload/inbound"
OUTBOUND = "/upload/outbound"
FILE_PATTERN = "partner_*"

INPUT_TYPES = {".csv": "csv", ".tsv": "tsv", ".json": "json"}
OUTPUT_FORMATS = {"csv": "csv", "tsv": "tsv", "parquet": "parquet", "fixed_width": "txt", "xml": "xml"}  # format -> extension


def sftp():
    from airflow.providers.sftp.hooks.sftp import SFTPHook

    return SFTPHook(ssh_conn_id=SFTP_CONN_ID)


def read_input(local_path: str, file_type: str):
    import pandas as pd

    if file_type == "json":
        return pd.read_json(local_path)
    return pd.read_csv(local_path, sep="\t" if file_type == "tsv" else ",")


def write_output(df, local_path: str, fmt: str) -> None:
    if fmt == "csv":
        df.to_csv(local_path, index=False)
    elif fmt == "tsv":
        df.to_csv(local_path, index=False, sep="\t")
    elif fmt == "parquet":
        df.to_parquet(local_path, index=False)
    elif fmt == "xml":
        df.to_xml(local_path, index=False, root_name="rows", row_name="row", parser="etree")
    elif fmt == "fixed_width":
        # Each column padded to its widest value (or header) + 2 spaces.
        text = df.astype(str)
        widths = {c: max(len(c), text[c].str.len().max()) + 2 for c in text.columns}
        lines = ["".join(c.ljust(widths[c]) for c in text.columns)]
        lines += ["".join(row[c].ljust(widths[c]) for c in text.columns) for _, row in text.iterrows()]
        with open(local_path, "w") as f:
            f.write("\n".join(lines) + "\n")


@dag(
    schedule="0 6 * * *",
    start_date=pendulum.datetime(2026, 11, 1, tz="Europe/London"),
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 2, "retry_delay": timedelta(minutes=5)},
    params={
        "output_format": Param(
            "all",
            enum=["all", *OUTPUT_FORMATS],
            description="Convert to one format, or 'all' for all five",
        ),
    },
    doc_md=__doc__,
    tags=["barclays-pov", "sftp", "file-formats"],
)
def sftp_any_file_format():

    wait_for_files = SFTPSensor(
        task_id="wait_for_files",
        sftp_conn_id=SFTP_CONN_ID,
        path=INBOUND,
        file_pattern=FILE_PATTERN,
        mode="reschedule",
        poke_interval=60,
        timeout=60 * 60,
    )

    @task
    def list_files() -> list[str]:
        from fnmatch import fnmatch

        hook = sftp()
        hook.create_directory(OUTBOUND)  # no-op if it already exists
        listing = hook.describe_directory(INBOUND)
        files = sorted(n for n, info in listing.items() if info["type"] == "file" and fnmatch(n, FILE_PATTERN))
        print(f"{len(files)} file(s) in {INBOUND}: {files}")
        return files

    @task
    def detect_and_log(name: str) -> dict:
        import os
        import tempfile

        file_type = INPUT_TYPES.get(os.path.splitext(name)[1].lower(), "unknown")
        with tempfile.TemporaryDirectory() as tmp:
            local = os.path.join(tmp, name)
            sftp().retrieve_file(f"{INBOUND}/{name}", local)
            info = {"name": name, "type": file_type, "size_bytes": os.path.getsize(local), "rows": None}
            if file_type != "unknown":
                df = read_input(local, file_type)
                info.update(rows=len(df), columns=list(df.columns))

        if file_type == "unknown":
            print(f"{name}: unknown type, {info['size_bytes']:,} bytes. Will be skipped.")
        else:
            print(f"{name}: {file_type}, {info['size_bytes']:,} bytes, {info['rows']} rows, columns {info['columns']}")
        return info

    @task
    def pick_formats(params) -> list[str]:
        chosen = params["output_format"]
        return list(OUTPUT_FORMATS) if chosen == "all" else [chosen]

    @task(map_index_template="{{ file['name'] }} -> {{ fmt }}")
    def convert(file: dict, fmt: str) -> dict:
        import os
        import tempfile

        from airflow.exceptions import AirflowSkipException

        if file["type"] == "unknown":
            raise AirflowSkipException(f"{file['name']}: unknown type, not converted")

        out_name = f"{os.path.splitext(file['name'])[0]}.{OUTPUT_FORMATS[fmt]}"
        with tempfile.TemporaryDirectory() as tmp:
            src, dst = os.path.join(tmp, file["name"]), os.path.join(tmp, out_name)
            hook = sftp()
            hook.retrieve_file(f"{INBOUND}/{file['name']}", src)
            df = read_input(src, file["type"])
            write_output(df, dst, fmt)
            hook.store_file(f"{OUTBOUND}/{out_name}", dst)

        print(f"{file['name']} ({file['type']}) -> {OUTBOUND}/{out_name}, {len(df)} rows")
        return {"file": file["name"], "input_type": file["type"], "format": fmt, "rows": len(df),
                "output": f"{OUTBOUND}/{out_name}", "status": "converted"}  # fmt: skip

    # Runs even if some conversions were skipped (unknown files), but not if any failed.
    @task(trigger_rule="none_failed")
    def write_summary(results, detected, dag_run) -> list[dict]:
        import csv
        import os
        import tempfile

        rows = [r for r in results if r]
        rows += [{"file": d["name"], "input_type": "unknown", "format": "-", "rows": None, "output": "-",
                  "status": "skipped (unknown type)"} for d in detected if d["type"] == "unknown"]  # fmt: skip

        print(f"{'file':<38}{'type':<9}{'format':<13}{'rows':>6}  status")
        for r in rows:
            print(f"{r['file']:<38}{r['input_type']:<9}{r['format']:<13}{r['rows']!s:>6}  {r['status']}")

        name = f"summary_{dag_run.run_after.strftime('%Y%m%dT%H%M%S')}.csv"
        with tempfile.TemporaryDirectory() as tmp:
            local = os.path.join(tmp, name)
            with open(local, "w", newline="") as f:
                writer = csv.DictWriter(f, fieldnames=["file", "input_type", "format", "rows", "output", "status"])
                writer.writeheader()
                writer.writerows(rows)
            sftp().store_file(f"{OUTBOUND}/{name}", local)
        print(f"Summary written to {OUTBOUND}/{name}")
        return rows

    files = list_files()
    detected = detect_and_log.expand(name=files)
    results = convert.expand(file=detected, fmt=pick_formats())  # every file x every format
    wait_for_files >> files
    write_summary(results, detected)


sftp_any_file_format()
