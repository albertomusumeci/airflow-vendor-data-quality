"""Vendor file ingestion and data quality pipeline (core logic).

Pure stdlib core (boto3 only needed for the S3 storage backend). The same
functions run under Apache Airflow (see dags/vendor_ingestion_dag.py),
from the CLI, and in the pytest suite, so every measured number reported for
this project comes from exactly this code path.
"""

from __future__ import annotations

import csv
import hashlib
import io
import json
import random
import time
import uuid
from datetime import date, timedelta
from pathlib import Path

HEADER = ["txn_id", "account_id", "amount", "currency", "value_date"]
CURRENCIES = ["EUR", "USD", "GBP", "CHF"]
VENDORS = ["vendor_a", "vendor_b", "vendor_c"]
CORRUPTION_KINDS = ["bad_schema", "ragged", "dup_ids", "stale_date", "negative_amount"]
MIN_ROWS_PER_FILE = 100


# ---------------------------------------------------------------- storage


class LocalStorage:
    """Filesystem-backed storage, keys are relative POSIX paths."""

    name = "local"

    def __init__(self, root: str | Path):
        self.root = Path(root)

    def _path(self, key: str) -> Path:
        return self.root / key

    def list_keys(self, prefix: str) -> list[str]:
        base = self._path(prefix)
        if not base.exists():
            return []
        return sorted(
            str(p.relative_to(self.root)).replace("\\", "/")
            for p in base.rglob("*")
            if p.is_file()
        )

    def get_bytes(self, key: str) -> bytes:
        return self._path(key).read_bytes()

    def put_bytes(self, key: str, data: bytes) -> None:
        path = self._path(key)
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(data)

    def delete(self, key: str) -> None:
        path = self._path(key)
        if path.exists():
            path.unlink()


class S3Storage:
    """S3 storage via boto3 (real AWS or LocalStack with an endpoint URL)."""

    name = "s3"

    def __init__(self, bucket: str, region: str = "us-east-1", endpoint_url: str | None = None):
        import boto3  # lazy: the local backend never needs it

        self.bucket = bucket
        self.client = boto3.client(
            "s3", region_name=region, endpoint_url=endpoint_url
        )

    def list_keys(self, prefix: str) -> list[str]:
        keys: list[str] = []
        paginator = self.client.get_paginator("list_objects_v2")
        for page in paginator.paginate(Bucket=self.bucket, Prefix=prefix):
            keys.extend(obj["Key"] for obj in page.get("Contents", []))
        return sorted(keys)

    def get_bytes(self, key: str) -> bytes:
        return self.client.get_object(Bucket=self.bucket, Key=key)["Body"].read()

    def put_bytes(self, key: str, data: bytes) -> None:
        self.client.put_object(Bucket=self.bucket, Key=key, Body=data)

    def delete(self, key: str) -> None:
        self.client.delete_object(Bucket=self.bucket, Key=key)


def make_storage(kind: str, target: str, endpoint_url: str | None = None, region: str = "us-east-1"):
    if kind == "s3":
        return S3Storage(target, region=region, endpoint_url=endpoint_url)
    return LocalStorage(target)


# -------------------------------------------------------------- generation


def corruption_plan(seed: int, n_files: int) -> list[str | None]:
    """Deterministic per-file corruption assignment (None = good file)."""
    rng = random.Random(seed)
    return rng.choices(
        [None, *CORRUPTION_KINDS], weights=[92, 2, 2, 2, 1, 1], k=n_files
    )


def _previous_day(logical_date: str) -> str:
    return (date.fromisoformat(logical_date) - timedelta(days=1)).isoformat()


def generate_partition(
    storage,
    logical_date: str,
    seed: int = 42,
    n_files: int = 200,
    rows_per_file: int = 250,
) -> dict[str, str | None]:
    """Write one day of synthetic vendor files; return {key: corruption or None}."""
    rng = random.Random(seed ^ 0x5EED)
    plan = corruption_plan(seed, n_files)
    ground_truth: dict[str, str | None] = {}
    for i, corruption in enumerate(plan):
        vendor = VENDORS[i % len(VENDORS)]
        key = f"raw/date={logical_date}/{vendor}_{logical_date}_part{i:03d}.csv"
        header = list(HEADER)
        if corruption == "bad_schema":
            header = ["txn_id", "account_id", "value", "currency", "value_date"]
        buffer = io.StringIO()
        writer = csv.writer(buffer)
        writer.writerow(header)
        for j in range(rows_per_file):
            row = [
                f"txn-{logical_date}-{i:03d}-{j:04d}",
                f"acct-{rng.randrange(1, 5000):04d}",
                f"{rng.uniform(1, 9999):.2f}",
                rng.choice(CURRENCIES),
                logical_date,
            ]
            if corruption == "ragged" and j == 10:
                row = row[:4]
            elif corruption == "dup_ids" and j == 10:
                row[0] = f"txn-{logical_date}-{i:03d}-0000"
            elif corruption == "stale_date":
                row[4] = _previous_day(logical_date)
            elif corruption == "negative_amount" and j < 5:
                row[2] = "-12.50"
            writer.writerow(row)
        storage.put_bytes(key, buffer.getvalue().encode("utf-8"))
        ground_truth[key] = corruption
    return ground_truth


# -------------------------------------------------------------- validation


def validate_csv(data: bytes, logical_date: str) -> tuple[bool, list[str], list[list[str]]]:
    """Validate one vendor file. Returns (ok, reasons, data rows)."""
    try:
        text = data.decode("utf-8")
    except UnicodeDecodeError:
        return False, ["decode_error"], []
    rows = list(csv.reader(io.StringIO(text)))
    if not rows:
        return False, ["empty_file"], []
    reasons: list[str] = []
    if rows[0] != HEADER:
        reasons.append("bad_schema")
    body = rows[1:]
    if len(body) < MIN_ROWS_PER_FILE:
        reasons.append("too_few_rows")
    seen: set[str] = set()
    for row in body:
        if len(row) != len(HEADER):
            reasons.append("ragged_row")
            continue
        txn_id, _account, amount, currency, value_date = row
        if txn_id in seen:
            reasons.append("duplicate_txn_id")
        seen.add(txn_id)
        try:
            if float(amount) <= 0:
                reasons.append("invalid_amount")
        except ValueError:
            reasons.append("invalid_amount")
        if currency not in CURRENCIES:
            reasons.append("invalid_currency")
        if value_date != logical_date:
            reasons.append("stale_or_future_date")
    reasons = sorted(set(reasons))
    return not reasons, reasons, body


def evaluate_detection(
    quarantined_keys: set[str], ground_truth: dict[str, str | None]
) -> dict[str, float | int]:
    """Precision/recall of corruption detection against the seeded ground truth."""
    corrupted = {k for k, kind in ground_truth.items() if kind is not None}
    tp = len(quarantined_keys & corrupted)
    fp = len(quarantined_keys - corrupted)
    fn = len(corrupted - quarantined_keys)
    precision = tp / (tp + fp) if (tp + fp) else 1.0
    recall = tp / (tp + fn) if (tp + fn) else 1.0
    return {
        "tp": tp,
        "fp": fp,
        "fn": fn,
        "precision": round(precision, 4),
        "recall": round(recall, 4),
    }


# ---------------------------------------------------------------- ingestion


def _sha256(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def run_ingestion(
    storage,
    logical_date: str,
    seed: int = 42,
    n_files: int = 200,
    rows_per_file: int = 250,
) -> dict:
    """Generate (if absent), validate, quarantine, publish curated, manifest.

    Idempotent per partition: rerunning reads the same raw files and
    rewrites the same curated output (sorted rows, stable hashes).
    """
    started = time.perf_counter()
    prefix = f"raw/date={logical_date}/"
    keys = storage.list_keys(prefix)
    generated = False
    if not keys:
        generate_partition(storage, logical_date, seed, n_files, rows_per_file)
        keys = storage.list_keys(prefix)
        generated = True

    curated_by_txn: dict[str, list[str]] = {}
    quarantine: list[dict] = []
    rows_total = 0
    for key in keys:
        data = storage.get_bytes(key)
        ok, reasons, body = validate_csv(data, logical_date)
        rows_total += len(body)
        if not ok:
            quarantine_key = f"quarantine/date={logical_date}/{key.rsplit('/', 1)[-1]}"
            storage.put_bytes(quarantine_key, data)
            quarantine.append(
                {"key": key, "quarantine_key": quarantine_key, "reasons": reasons, "sha256": _sha256(data)}
            )
            continue
        for row in body:
            curated_by_txn.setdefault(row[0], row)

    buffer = io.StringIO()
    writer = csv.writer(buffer)
    writer.writerow(HEADER)
    for txn_id in sorted(curated_by_txn):
        writer.writerow(curated_by_txn[txn_id])
    curated_bytes = buffer.getvalue().encode("utf-8")
    curated_key = f"curated/date={logical_date}/records.csv"
    storage.put_bytes(curated_key, curated_bytes)

    quarantined_rows = sum(
        len(validate_csv(storage.get_bytes(q["key"]), logical_date)[2])
        for q in quarantine
    )
    run_id = str(uuid.uuid4())
    manifest = {
        "run_id": run_id,
        "logical_date": logical_date,
        "seed": seed,
        "generated": generated,
        "storage": storage.name,
        "files_total": len(keys),
        "files_curated": len(keys) - len(quarantine),
        "files_quarantined": len(quarantine),
        "rows_total": rows_total,
        "rows_curated": len(curated_by_txn),
        # Cross-file collisions dropped by the global txn_id dedupe.
        "duplicates_dropped": rows_total - quarantined_rows - len(curated_by_txn),
        "quarantine": quarantine,
        "curated_key": curated_key,
        "curated_sha256": _sha256(curated_bytes),
        "duration_seconds": round(time.perf_counter() - started, 3),
    }
    manifest_bytes = json.dumps(manifest, indent=2, sort_keys=True).encode("utf-8")
    storage.put_bytes(f"manifests/date={logical_date}/{run_id}.json", manifest_bytes)
    storage.put_bytes(f"manifests/date={logical_date}/latest.json", manifest_bytes)
    return manifest


def backfill_partition(
    storage,
    logical_date: str,
    seed: int = 42,
    n_files: int = 200,
    rows_per_file: int = 250,
) -> dict:
    """Restore one date partition from its raw files (replayable backfill)."""
    started = time.perf_counter()
    storage.delete(f"curated/date={logical_date}/records.csv")
    manifest = run_ingestion(storage, logical_date, seed, n_files, rows_per_file)
    manifest["backfill_seconds"] = round(time.perf_counter() - started, 3)
    return manifest
