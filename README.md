# Airflow Vendor Data Ingestion & Quality Pipeline

**Daily vendor files in. Trusted, curated data out, with every bad file quarantined, explained, and provable.**

[![Python](https://img.shields.io/badge/Python-3.12%2B-blue?logo=python&logoColor=white)](https://www.python.org/)
[![Apache Airflow](https://img.shields.io/badge/Apache%20Airflow-2.10.5-017CEE?logo=apacheairflow&logoColor=white)](https://airflow.apache.org/)
[![Docker](https://img.shields.io/badge/Docker-ready-2496ED?logo=docker&logoColor=white)](https://www.docker.com/)
[![Storage](https://img.shields.io/badge/AWS%20S3%20%2F%20LocalStack-compatible-232F3E?logo=awss3&logoColor=white)](https://localstack.cloud/)
[![Tests](https://img.shields.io/badge/tests-7_passed_by_default-brightgreen)](tests/test_pipeline.py)
[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](LICENSE)

![Airflow Graph view: generate_files → ingest_and_validate → publish_quality_report, all green](docs/images/airflow-graph-view.jpg)

*The DAG in the Airflow Web UI (Graph view): three tasks, two dependencies, one successful run, trigger it yourself in 2 minutes with the [Docker quickstart](#quickstart-a-visual-airflow--localstack-in-docker-recommended).*

---

## Table of contents

- [The problem](#the-problem--why-this-exists)
- [What this project does](#what-this-project-does)
- [Architecture](#architecture)
- [Measured results](#measured-results-seed-42-one-day-partition)
- [Quickstart A, Visual (Airflow + LocalStack in Docker, recommended)](#quickstart-a-visual-airflow--localstack-in-docker-recommended)
- [Quickstart B, Local core, no Docker](#quickstart-b-local-core-no-docker)
- [CLI reference](#cli-reference)
- [Configuration](#configuration)
- [Project layout](#project-layout)
- [Design decisions](#design-decisions-worth-stealing)
- [Testing & CI](#testing--ci)
- [Configuration and secrets](#configuration-and-secrets)
- [Troubleshooting](#troubleshooting)
- [Honest scope & limitations](#honest-scope--limitations)
- [Documentation](#documentation)
- [License](#license)

---

## The problem: why this exists

Every day, suppliers ("vendors") send data files, transactions, measurements, sales records, and downstream teams build reports and decisions on top of them. The failure mode is silent: **one corrupted file** (wrong columns, duplicated rows, yesterday's date, negative amounts) lands in the trusted dataset and quietly poisons every report built on it. By the time someone notices, nobody can say which files were bad, why, or what the output was computed from.

This project is the industrial answer to that failure mode, built small enough to run entirely on your machine:

| Need | Mechanism here |
|---|---|
| *"Never trust a file unseen"* | Every file is validated at the gate: exact schema, row volume, row shape, unique ids, amount/currency sanity, partition-date freshness. |
| *"Bad data must not disappear, and must not pass"* | Rejected files are copied **untouched** to a quarantine area with every violation reason and a SHA256 hash recorded. |
| *"One clean dataset per day"* | Passing rows are merged, deduplicated, sorted, and published as a single curated dataset per date partition, byte-deterministic. |
| *"Prove what ran"* | Each run writes a provenance manifest: counts, quarantine reasons, output hash, duration, storage backend. |
| *"Fix yesterday without redoing everything"* | Backfill deletes one date's output and replays it from the immutable raw files, reproducing the **identical** curated hash. |

## What this project does

1. **Lands** 200 synthetic vendor CSV files (250 rows each) for one day-partition in S3-compatible storage, including a fixed ~8% of deliberately corrupted files with known ground truth.
2. **Validates** every file against the contract (`txn_id, account_id, amount, currency, value_date`) and collects *all* violation reasons per file.
3. **Quarantines** the 16 corrupted files with reasons (`bad_schema`, `ragged_row`, `duplicate_txn_id`, `stale_or_future_date`, `invalid_amount`, …) and hashes.
4. **Publishes** 46,000 curated rows as `curated/date=<day>/records.csv` with a SHA256 fingerprint, plus a run manifest.
5. **Reports** a human-readable quality report (`reports/date=<day>/quality_report.json`) with an alert string whenever anything was quarantined.
6. **Orchestrates** all of it as a 3-task Apache Airflow DAG (`generate_files >> ingest_and_validate >> publish_quality_report`) you can watch, trigger, and backfill from the Web UI, or run headlessly from the CLI.

The same stdlib-only Python core powers the tests, the CLI, the benchmark, and the DAG, so every measured number comes from exactly one code path.

## Architecture

```mermaid
flowchart LR
    V["Vendor files<br/>(CSV, 200/day)"] --> RAW[("S3 bucket<br/>raw/date=…/")]
    RAW --> DAG{{"Airflow DAG<br/>vendor_ingestion"}}
    DAG --> VAL["Validate every file<br/>schema · rows · ids · amounts · dates"]
    VAL -->|pass| CUR[("curated/<br/>46,000 rows + SHA256")]
    VAL -->|fail| QUAR[("quarantine/<br/>untouched + reasons + hash")]
    CUR --> MAN[("manifests/<br/>counts · hash · duration")]
    QUAR --> MAN
    MAN --> REP[("reports/<br/>quality report + alert")]
    REP -.backfill: delete + replay one date.-> DAG
```

| Component | Role | Why it's here |
|---|---|---|
| **Apache Airflow 2.10.5** | Schedules, retries, and *shows* the workflow (Grid + Graph views, run history, logs) | "Run this daily, in this order, and show me what happened" is orchestration, Airflow is the standard tool for it. |
| **LocalStack (S3 emulator)** | Local stand-in for AWS S3 on port 4566 | Identical boto3 code path to real AWS, zero cost, nothing leaves the machine. |
| **`vendor_pipeline/pipeline.py`** | Storage abstraction, seeded generator, validator, ingestion, quarantine, curated publish, backfill | Stdlib-only and unit-testable in seconds; Airflow/CLI are thin shells over it. |
| **Seeded synthetic corruption** | Generator corrupts a known ~8% of files (5 classes) and returns the ground-truth map | Detection quality (precision/recall) is only measurable against known-bad inputs, no vibes, only facts. |
| **Provenance manifest** | JSON receipt per run: counts, reasons, hashes, timings | Anyone can later prove exactly what was processed and how. |

## Measured results (seed 42, one day partition)

Re-verified end-to-end before publication (tests, benchmark, Docker UI run). Timings are machine-dependent; the curated hash is deterministic and reproduced **identically** on every run.

| Metric | Measured |
|---|---|
| Partition size | 200 files × 250 rows = **50,000 rows** |
| Generation | 0.298 s |
| Ingestion (local storage) | **0.956 s**, 209 files/s, 52,301 rows/s (re-run: 0.844 s) |
| Corrupted files blocked | **16 / 200 (8%)**, bad_schema 4, ragged 4, dup_ids 2, stale_date 2, negative_amount 4 |
| Detection vs seeded ground truth | **Precision 1.0 · Recall 1.0** (TP 16, FP 0, FN 0) on the seeded classes |
| Curated output | **46,000 rows**, SHA256 `af7c9d69…ee346` (identical across runs and backfills) |
| Backfill restore | 0.207 s, identical curated hash |
| Airflow `tasks test` (Docker) | 3/3 tasks SUCCESS, 220 objects in S3 |
| Airflow Web UI manual run | **success in 14 s**, 3/3 tasks green in Grid + Graph views |
| Test suite | **7 passed by default** plus 1 opt-in S3 round trip smoke test |

![Airflow Grid/Details view: 1 run, total success, 14 s duration, 3 tasks](docs/images/airflow-grid-view.png)

*Grid/Details view of the same run: 1 total success, 14-second duration, green squares for all three tasks on the left.*

## Quickstart A: Visual (Airflow + LocalStack in Docker, recommended)

**Prerequisites:** [Docker Desktop](https://www.docker.com/products/docker-desktop/) (running) and Git (optional). No cloud account, no API keys, no paid services, everything runs on `localhost`.

```powershell
# 0: Configure local credentials (never committed)
Copy-Item .env.example .env   # then set AIRFLOW_ADMIN_* and your local AWS values in .env

# 1: Start the whole system (Airflow webserver + scheduler + LocalStack)
docker compose up -d

# 2: Create the bucket the pipeline reads/writes
docker compose exec -T localstack awslocal s3 mb s3://vendor-raw
```

Then open **http://localhost:8080** and sign in with the Airflow admin user you configured in `.env` (created at container start from `AIRFLOW_ADMIN_USERNAME` and `AIRFLOW_ADMIN_PASSWORD`):

1. Click **`vendor_ingestion`** in the DAGs list.
2. Press the blue **▶ play (Trigger)** button, top right. Optionally set the conf `{"logical_date": "2026-01-15"}` to process that partition; otherwise the run uses its own date.
3. Watch it live: **Grid view** (task × run matrix, green = success) and **Graph view** (the 3 task boxes with dependency arrows, screenshot at the top of this README).
4. Verify the output: `docker compose exec -T localstack awslocal s3 ls --recursive s3://vendor-raw`, expect **220 objects** (200 raw + 16 quarantine + 1 curated + 2 manifests + 1 report).

Prefer headless per-task verification? `airflow tasks test` runs one task immediately without the scheduler:

```powershell
docker compose run --rm airflow bash -c "airflow db migrate && airflow tasks test vendor_ingestion generate_files 2026-01-15 && airflow tasks test vendor_ingestion ingest_and_validate 2026-01-15 && airflow tasks test vendor_ingestion publish_quality_report 2026-01-15"
```

Stop everything with `docker compose down`.

<details>
<summary><b>Same commands on macOS / Linux (bash)</b></summary>

```bash
docker compose up -d
docker compose exec -T localstack awslocal s3 mb s3://vendor-raw
# → open http://localhost:8080, sign in with your configured admin user, trigger vendor_ingestion
docker compose exec -T localstack awslocal s3 ls --recursive s3://vendor-raw
docker compose down   # when done
```
</details>

## Quickstart B: Local core, no Docker

**Prerequisites:** Python 3.12+.

```powershell
python -m venv .venv
.\.venv\Scripts\python.exe -m pip install -r requirements-dev.txt
.\.venv\Scripts\python.exe -m pytest tests -q          # 7 passed, 1 skipped
.\.venv\Scripts\python.exe scripts\benchmark.py        # timed run + detection score + backfill check
.\.venv\Scripts\python.exe -m vendor_pipeline.cli run --date 2026-01-15
.\.venv\Scripts\python.exe -m vendor_pipeline.cli backfill --date 2026-01-15
```

Each CLI command prints the full JSON manifest (counts, quarantine reasons, curated SHA256, detection precision/recall). On macOS/Linux use `python3 -m venv .venv` and `.venv/bin/python …` instead.

## CLI reference

```
python -m vendor_pipeline.cli run     --date 2026-01-15 [options]
python -m vendor_pipeline.cli backfill --date 2026-01-15 [options]
```

| Option | Default | Meaning |
|---|---|---|
| `--date` | *(required)* | Logical partition date, `YYYY-MM-DD` |
| `--seed` | `42` | Seed for synthetic generation + corruption plan (same seed ⇒ same bytes) |
| `--files` | `200` | Vendor files per partition |
| `--rows-per-file` | `250` | Data rows per file |
| `--storage` | `local` | `local` (disk) or `s3` |
| `--data-dir` | `data` | Local root folder (local backend) |
| `--bucket` | `vendor-raw` | S3 bucket (s3 backend) |
| `--endpoint-url` | not set | S3 endpoint override (e.g. `http://localhost:4566` for LocalStack) |
| `--region` | `us-east-1` | AWS region |

Example, same pipeline against LocalStack from the host:

```powershell
.\.venv\Scripts\python.exe -m vendor_pipeline.cli run --date 2026-01-15 --storage s3 --bucket vendor-raw --endpoint-url http://localhost:4566
```

## Configuration

The DAG and Docker services are configured by environment variables (no code edits needed):

| Variable | Used by | Meaning |
|---|---|---|
| `VENDOR_STORAGE` | DAG | `local` (default) or `s3` |
| `VENDOR_S3_BUCKET` | DAG | Bucket name when `VENDOR_STORAGE=s3` (default `vendor-raw`) |
| `VENDOR_DATA_DIR` | DAG | Local root when local (default `/opt/airflow/data` in Docker) |
| `VENDOR_SEED` / `VENDOR_FILES` / `VENDOR_ROWS_PER_FILE` | DAG | Partition shape (defaults 42 / 200 / 250) |
| `AWS_ENDPOINT_URL` | DAG + CLI | LocalStack endpoint in Docker (`http://localstack:4566`); unset = real AWS |
| `AWS_DEFAULT_REGION`, `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY` | boto3 | Standard AWS settings from your environment or `.env`; for LocalStack use any local-only dummy values you set yourself |
| `AIRFLOW_ADMIN_USERNAME` / `AIRFLOW_ADMIN_PASSWORD` / `AIRFLOW_ADMIN_EMAIL` | Docker stack | Web UI admin user created at container start when username and password are set in `.env` (see `.env.example`) |

Switching from the local demo to real AWS S3 is exactly these variables, the boto3 code path is identical.

## Project layout

```
.
├── vendor_pipeline/
│   ├── pipeline.py        # storage (local/S3), generator, validator, ingestion, backfill
│   └── cli.py             # run / backfill commands, JSON manifest + detection score out
├── dags/
│   └── vendor_ingestion_dag.py   # generate_files >> ingest_and_validate >> publish_quality_report
├── scripts/
│   └── benchmark.py       # timed generation + ingestion + backfill, JSON out
├── tests/
│   └── test_pipeline.py   # determinism, corruption classes, idempotency, backfill hash, S3 smoke
├── docs/images/           # Airflow UI screenshots used in this README
├── Dockerfile             # apache/airflow:2.10.5 + boto3
├── docker-compose.yml     # airflow (webserver+scheduler) + localstack services
├── requirements.txt       # boto3 only, the core is stdlib-only
├── requirements-dev.txt
├── .github/workflows/ci.yml
├── .env.example           # local configuration template (copy to .env, never commit .env)
└── docs/DEVELOPMENT.md    # developer guide: architecture, runbook, implementation notes
```

## Design decisions worth stealing

- **One storage interface, two backends.** `LocalStorage` and `S3Storage` expose the same four verbs (`list_keys`, `get_bytes`, `put_bytes`, `delete`); everything above them is storage-agnostic. That's why identical code paths run in pytest, the CLI, Airflow, and against real AWS, and why `boto3` is imported lazily, only when S3 is selected.
- **Sorted keys, sorted output, deduplicated reasons.** Determinism is a feature: the curated file and the manifests are byte-stable across runs, which is what makes the SHA256 meaningful and backfills verifiable.
- **Collect all reasons, don't fail fast.** A manifest that says only "bad" is useless for triage; one listing every violation per file is actionable, and comparable across runs.
- **Manifest written last.** A crashed run never leaves a `latest.json` pointer describing output that doesn't exist.
- **Seeded ground truth.** The corruption plan depends only on `(seed, n_files)`, so changing file sizes never changes which files are corrupted, benchmarks stay comparable, and precision/recall are measured facts.
- **Delete-first backfill.** If a replay crashes halfway, an *absent* curated file is an honest signal; a stale one would masquerade as success.

## Testing & CI

```powershell
.\.venv\Scripts\python.exe -m pytest tests -q
```

The suite has 8 tests in total: 7 run by default and pass locally, covering deterministic generation (same seed, identical bytes), each corruption kind being caught by validation, quarantine/curated counts against ground truth (precision/recall 1.0 on the seeded classes), idempotent re-runs (same curated SHA256) and backfill restoring the original hash. The remaining test, `test_s3_roundtrip`, is opt-in: it is skipped unless `VENDOR_TEST_S3_ENDPOINT` is set, in which case it exercises a put/get/delete round trip against that S3 compatible endpoint (LocalStack or AWS); the Docker verification above covers the S3 path end to end.

GitHub Actions (`.github/workflows/ci.yml`) runs the same suite plus a small benchmark smoke test on every push and pull request.

## Configuration and secrets

Configuration comes from environment variables and a local `.env` file (see `.env.example`); `.env` is gitignored and must never be committed. Set your own Airflow admin user and local-only AWS values in `.env` before starting the Docker stack, and keep the stack bound to `localhost`.

## Troubleshooting

| Symptom | Fix |
|---|---|
| `docker ps`: cannot connect to the daemon | Docker Desktop isn't running, start it, wait for the engine, retry. |
| SQLite + LocalExecutor complaint | Pair SQLite with `SequentialExecutor` (as here), or use Postgres for real deployments. |
| `NoSuchBucket` from S3 calls | Create the bucket first: `docker compose exec -T localstack awslocal s3 mb s3://vendor-raw`. |
| Login at `:8080` fails | The admin user is created at container start only when `AIRFLOW_ADMIN_USERNAME` and `AIRFLOW_ADMIN_PASSWORD` are set in `.env`; check `docker compose exec -T airflow airflow users list`, or recreate with `docker compose up -d airflow` after setting them. |
| REST API returns `401 Unauthorized` | The API needs the basic-auth backend in addition to the browser-session backend (already set in the compose file). On Windows, send the JSON body from a file (`curl.exe -d @file.json`), inline JSON quoting is fragile in PowerShell. |
| Task fails to import `vendor_pipeline` | Run from the repo root locally; in Docker, `PYTHONPATH=/opt/airflow` is set by the compose file. |
| Port 4566 or 8080 already in use | Stop the conflicting service or change the host side of the port mapping. |
| 1 test skipped | Expected by design: `test_s3_roundtrip` is opt-in and only runs when `VENDOR_TEST_S3_ENDPOINT` is set; the Docker run covers the S3 path. |

## Honest scope & limitations

- **Detection scores are scoped:** precision/recall of 1.0 is measured on the five seeded corruption classes the validators check. It proves the checks work; it is not a claim about arbitrary corruption in real vendor feeds.
- **Demo-grade Airflow:** SQLite + `SequentialExecutor` is the correct single-node demo pairing, not a production topology (use Postgres + a scalable executor to run tasks concurrently).
- **Stale files are quarantined** (safe default). A per-partition "reopen window" policy for late-arriving files is the natural next feature, along with distributional drift checks (amount/volume anomalies).
- **Synthetic data only:** no real vendor feeds, no cloud resources, no paid services anywhere in this project.

## Documentation

- **[docs/DEVELOPMENT.md](docs/DEVELOPMENT.md)**, developer guide: architecture and design decisions, operational runbook with verification steps, and a module-by-module implementation walkthrough.

## License

MIT, see [LICENSE](LICENSE). Use it, learn from it, build on it.
