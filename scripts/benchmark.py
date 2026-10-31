"""Measure the pipeline on one synthetic day partition + one backfill.

Usage (from the repo root, local storage):
    python scripts/benchmark.py [--files 200] [--rows-per-file 250] [--seed 42]
Prints a single JSON object with every measured number.
"""

from __future__ import annotations

import argparse
import json
import shutil
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from vendor_pipeline.pipeline import (  # noqa: E402
    LocalStorage,
    backfill_partition,
    corruption_plan,
    evaluate_detection,
    generate_partition,
    run_ingestion,
)


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--files", type=int, default=200)
    parser.add_argument("--rows-per-file", type=int, default=250)
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--date", default="2026-01-15")
    args = parser.parse_args()

    root = Path("data-benchmark")
    if root.exists():
        shutil.rmtree(root)
    storage = LocalStorage(root)

    t0 = time.perf_counter()
    truth = generate_partition(storage, args.date, args.seed, args.files, args.rows_per_file)
    generation_seconds = round(time.perf_counter() - t0, 3)

    manifest = run_ingestion(storage, args.date, args.seed, args.files, args.rows_per_file)
    detection = evaluate_detection({q["key"] for q in manifest["quarantine"]}, truth)
    expected_rows = sum(1 for kind in truth.values() if kind is None) * args.rows_per_file

    restored = backfill_partition(storage, args.date, args.seed, args.files, args.rows_per_file)

    print(json.dumps({
        "logical_date": args.date,
        "seed": args.seed,
        "files": args.files,
        "rows_per_file": args.rows_per_file,
        "generation_seconds": generation_seconds,
        "files_total": manifest["files_total"],
        "files_curated": manifest["files_curated"],
        "files_quarantined": manifest["files_quarantined"],
        "rows_total": manifest["rows_total"],
        "rows_curated": manifest["rows_curated"],
        "expected_curated_rows": expected_rows,
        "duration_seconds": manifest["duration_seconds"],
        "files_per_second": round(manifest["files_total"] / max(manifest["duration_seconds"], 0.001), 1),
        "rows_per_second": round(manifest["rows_total"] / max(manifest["duration_seconds"], 0.001), 1),
        "detection": detection,
        "corruption_plan_counts": {
            kind: corruption_plan(args.seed, args.files).count(kind)
            for kind in sorted({k for k in corruption_plan(args.seed, args.files) if k})
        },
        "curated_sha256": manifest["curated_sha256"],
        "backfill_seconds": restored["backfill_seconds"],
        "backfill_hash_matches": restored["curated_sha256"] == manifest["curated_sha256"],
        "backfill_rows_curated": restored["rows_curated"],
    }, indent=2, sort_keys=True))


if __name__ == "__main__":
    main()
