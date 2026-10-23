import os

import pytest

from vendor_pipeline.pipeline import (
    HEADER,
    LocalStorage,
    backfill_partition,
    corruption_plan,
    evaluate_detection,
    generate_partition,
    run_ingestion,
    validate_csv,
)

DATE = "2026-01-15"


@pytest.fixture()
def storage(tmp_path):
    return LocalStorage(tmp_path / "data")


def test_generation_is_deterministic(storage):
    first = generate_partition(storage, DATE, seed=7, n_files=10, rows_per_file=120)
    blobs_first = {
        key: storage.get_bytes(key) for key in storage.list_keys(f"raw/date={DATE}/")
    }
    other = LocalStorage(storage.root.parent / "other")
    generate_partition(other, DATE, seed=7, n_files=10, rows_per_file=120)
    blobs_second = {
        key: other.get_bytes(key) for key in other.list_keys(f"raw/date={DATE}/")
    }
    assert blobs_first == blobs_second
    assert len(first) == 10


def test_validate_catches_each_corruption_kind(storage):
    truth = generate_partition(storage, DATE, seed=42, n_files=200, rows_per_file=250)
    by_kind = {}
    for key, kind in truth.items():
        by_kind.setdefault(kind, key)
    for kind in ("bad_schema", "ragged", "dup_ids", "stale_date", "negative_amount"):
        assert kind in by_kind, f"seed 42 plan misses {kind}"
        ok, reasons, _rows = validate_csv(storage.get_bytes(by_kind[kind]), DATE)
        assert not ok, kind
    ok, reasons, rows = validate_csv(storage.get_bytes(by_kind[None]), DATE)
    assert ok and reasons == []
    assert len(rows) == 250


def test_validate_rejects_bad_header_and_short_file():
    data = b"a,b,c\n1,2,3\n"
    ok, reasons, _ = validate_csv(data, DATE)
    assert not ok
    assert "bad_schema" in reasons
    assert "too_few_rows" in reasons
    assert HEADER == ["txn_id", "account_id", "amount", "currency", "value_date"]


def test_run_ingestion_quarantines_and_publishes(storage):
    truth = generate_partition(storage, DATE, seed=42, n_files=200, rows_per_file=250)
    manifest = run_ingestion(storage, DATE, seed=42, n_files=200, rows_per_file=250)
    corrupted = {k for k, kind in truth.items() if kind is not None}
    assert manifest["files_total"] == 200
    assert manifest["files_quarantined"] == len(corrupted)
    assert manifest["files_curated"] == 200 - len(corrupted)
    assert manifest["rows_curated"] == (200 - len(corrupted)) * 250
    assert manifest["curated_sha256"]

    detection = evaluate_detection({q["key"] for q in manifest["quarantine"]}, truth)
    assert detection["precision"] == 1.0
    assert detection["recall"] == 1.0
    assert detection["fp"] == 0
    assert detection["fn"] == 0

    curated_keys = storage.list_keys(f"curated/date={DATE}/")
    assert curated_keys == [f"curated/date={DATE}/records.csv"]
    quarantine_keys = storage.list_keys(f"quarantine/date={DATE}/")
    assert len(quarantine_keys) == len(corrupted)
    manifests = storage.list_keys(f"manifests/date={DATE}/")
    assert f"manifests/date={DATE}/latest.json" in manifests


def test_run_is_idempotent_per_partition(storage):
    generate_partition(storage, DATE, seed=42, n_files=50, rows_per_file=250)
    first = run_ingestion(storage, DATE, seed=42, n_files=50, rows_per_file=250)
    second = run_ingestion(storage, DATE, seed=42, n_files=50, rows_per_file=250)
    assert first["curated_sha256"] == second["curated_sha256"]
    assert first["rows_curated"] == second["rows_curated"]


def test_backfill_restores_partition_hash(storage):
    generate_partition(storage, DATE, seed=42, n_files=50, rows_per_file=250)
    first = run_ingestion(storage, DATE, seed=42, n_files=50, rows_per_file=250)
    restored = backfill_partition(storage, DATE, seed=42, n_files=50, rows_per_file=250)
    assert restored["curated_sha256"] == first["curated_sha256"]
    assert restored["rows_curated"] == first["rows_curated"]
    assert "backfill_seconds" in restored


def test_corruption_plan_shape():
    plan = corruption_plan(seed=42, n_files=200)
    assert len(plan) == 200
    corrupted = [k for k in plan if k is not None]
    assert 0 < len(corrupted) < 40  # roughly 8 cannot be a fluke at n=200


@pytest.mark.skipif(
    not os.environ.get("VENDOR_TEST_S3_ENDPOINT"),
    reason="set VENDOR_TEST_S3_ENDPOINT (e.g. LocalStack) to run the S3 smoke test",
)
def test_s3_roundtrip():
    from vendor_pipeline.pipeline import S3Storage

    storage = S3Storage(
        "vendor-raw",
        region=os.environ.get("AWS_DEFAULT_REGION", "us-east-1"),
        endpoint_url=os.environ["VENDOR_TEST_S3_ENDPOINT"],
    )
    storage.put_bytes("smoke/probe.txt", b"ok")
    assert storage.get_bytes("smoke/probe.txt") == b"ok"
    storage.delete("smoke/probe.txt")
    assert storage.list_keys("smoke/") == []
