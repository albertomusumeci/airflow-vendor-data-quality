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


