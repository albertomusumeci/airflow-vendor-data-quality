"""Command line entry point: run, backfill and evaluate one partition."""

from __future__ import annotations

import argparse
import json

from vendor_pipeline.pipeline import (
    backfill_partition,
    corruption_plan,
    evaluate_detection,
    make_storage,
    run_ingestion,
)


def _storage(args):
    return make_storage(
        args.storage,
        args.bucket if args.storage == "s3" else args.data_dir,
        endpoint_url=args.endpoint_url or None,
        region=args.region,
    )


def main() -> None:
    parser = argparse.ArgumentParser(prog="vendor_pipeline")
    sub = parser.add_subparsers(dest="command", required=True)

    for name in ("run", "backfill"):
        p = sub.add_parser(name)
        p.add_argument("--date", required=True, help="Logical date, YYYY-MM-DD")
        p.add_argument("--seed", type=int, default=42)
        p.add_argument("--files", type=int, default=200)
        p.add_argument("--rows-per-file", type=int, default=250)
        p.add_argument("--storage", choices=["local", "s3"], default="local")
        p.add_argument("--data-dir", default="data")
        p.add_argument("--bucket", default="vendor-raw")
        p.add_argument("--endpoint-url", default="")
        p.add_argument("--region", default="us-east-1")

    args = parser.parse_args()
    storage = _storage(args)
    if args.command == "run":
        manifest = run_ingestion(
            storage, args.date, args.seed, args.files, args.rows_per_file
        )
    else:
        manifest = backfill_partition(
            storage, args.date, args.seed, args.files, args.rows_per_file
        )

    plan = corruption_plan(args.seed, args.files)
    keys = storage.list_keys(f"raw/date={args.date}/")
    ground_truth = {key: plan[i] for i, key in enumerate(keys)}
    quarantined = {q["key"] for q in manifest["quarantine"]}
    manifest["detection"] = evaluate_detection(quarantined, ground_truth)
    print(json.dumps(manifest, indent=2, sort_keys=True))


if __name__ == "__main__":
    main()
