"""Airflow DAG: ingest synthetic vendor files, validate, quarantine, publish.

Storage is local by default and S3 (real AWS or LocalStack) when
VENDOR_STORAGE=s3 and VENDOR_S3_BUCKET is set. Run manually or backfill
with `airflow dags trigger vendor_ingestion --conf '{"logical_date": "2026-01-15"}'`
(or `airflow tasks test` per task; see docs/DEVELOPMENT.md).
"""

import json
import os
from datetime import datetime

from airflow import DAG
from airflow.operators.python import PythonOperator

from vendor_pipeline.pipeline import generate_partition, make_storage, run_ingestion

SEED = int(os.environ.get("VENDOR_SEED", "42"))
N_FILES = int(os.environ.get("VENDOR_FILES", "200"))
ROWS_PER_FILE = int(os.environ.get("VENDOR_ROWS_PER_FILE", "250"))


def _storage():
    kind = os.environ.get("VENDOR_STORAGE", "local")
    target = (
        os.environ.get("VENDOR_S3_BUCKET", "vendor-raw")
        if kind == "s3"
        else os.environ.get("VENDOR_DATA_DIR", "/opt/airflow/data")
    )
    return make_storage(
        kind,
        target,
        endpoint_url=os.environ.get("AWS_ENDPOINT_URL") or None,
        region=os.environ.get("AWS_DEFAULT_REGION", "us-east-1"),
    )


def _logical_date(context) -> str:
    conf = context.get("dag_run").conf if context.get("dag_run") else None
    if conf and conf.get("logical_date"):
        return conf["logical_date"]
    return context["logical_date"].date().isoformat()


def generate_files(**context) -> None:
    storage = _storage()
    logical_date = _logical_date(context)
    if storage.list_keys(f"raw/date={logical_date}/"):
        print(f"raw partition {logical_date} already present, skipping generation")
        return
    truth = generate_partition(storage, logical_date, SEED, N_FILES, ROWS_PER_FILE)
    corrupted = sum(1 for kind in truth.values() if kind is not None)
    print(f"generated {len(truth)} files for {logical_date} ({corrupted} corrupted by seed)")


def ingest_and_validate(**context) -> dict:
    manifest = run_ingestion(
        _storage(), _logical_date(context), SEED, N_FILES, ROWS_PER_FILE
    )
    print(json.dumps({k: manifest[k] for k in (
        "files_total", "files_curated", "files_quarantined",
        "rows_curated", "curated_sha256", "duration_seconds",
    )}, indent=2))
    return manifest


def publish_quality_report(**context) -> None:
    storage = _storage()
    logical_date = _logical_date(context)
    manifest = json.loads(
        storage.get_bytes(f"manifests/date={logical_date}/latest.json")
    )
    report = {
        "logical_date": logical_date,
        "run_id": manifest["run_id"],
        "files_total": manifest["files_total"],
        "files_quarantined": manifest["files_quarantined"],
        "rows_curated": manifest["rows_curated"],
        "quarantine_reasons": sorted(
            {reason for q in manifest["quarantine"] for reason in q["reasons"]}
        ),
        "alert": (
            f"{manifest['files_quarantined']} files quarantined on {logical_date}"
            if manifest["files_quarantined"]
            else None
        ),
    }
    payload = json.dumps(report, indent=2, sort_keys=True).encode()
    storage.put_bytes(f"reports/date={logical_date}/quality_report.json", payload)
    print(json.dumps(report, indent=2, sort_keys=True))


with DAG(
    dag_id="vendor_ingestion",
    description="Ingest synthetic vendor files, validate quality, quarantine, publish curated.",
    schedule=None,
    catchup=False,
    start_date=datetime(2026, 1, 1),
    tags=["vendor-data", "data-quality"],
) as dag:
    generate = PythonOperator(task_id="generate_files", python_callable=generate_files)
    ingest = PythonOperator(task_id="ingest_and_validate", python_callable=ingest_and_validate)
    report = PythonOperator(task_id="publish_quality_report", python_callable=publish_quality_report)
    generate >> ingest >> report
