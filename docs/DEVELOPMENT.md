# Developer Guide: Airflow Vendor Data Ingestion and Quality Pipeline

## What you will build, in plain words

Imagine a company that every day receives hundreds of data files from
external suppliers ("vendors"): sales records, transactions, measurements.
Those files land somewhere central, and other teams build reports and
decisions on top of them. The nightmare scenario: one file arrives
corrupted (wrong columns, duplicated rows, yesterday's date) and quietly
poisons every report built on it.

You will build a small, honest version of the industrial solution to that
problem:

1. Vendor files land in **object storage** (an S3 bucket, emulated locally).
2. An **Apache Airflow** workflow (a "DAG") runs on a schedule: it reads one
   day of files, **validates** each file (schema, row count, uniqueness,
   amounts, freshness), sends bad files to a **quarantine** area with a
   written reason, and publishes the good rows as one **curated** dataset.
3. Every run writes a **provenance manifest**: counts, per-file SHA256
   hashes, and durations, so anyone can later prove exactly what was
   processed and how.
4. If a day's output is broken or deleted, a **backfill** rebuilds just
   that date from the original raw files and reproduces the identical
   output hash.

Everything is free and local: no cloud account, no paid service. The same
code runs against a folder on disk, against LocalStack's S3 emulator, or
against real AWS S3 by changing five environment variables.

**How to use this guide:** read it top to bottom the first time. Every
step says *why* it exists before *how* to run it, defines technical words
the first time they appear, and shows the output you should see so you can
verify each step before moving on. If a command output differs from what
is shown, stop and check the "Common errors" section near the end.

**Measured results (this exact build, one day partition, seed 42):**

| Metric | Measured |
| --- | --- |
| Partition size | 200 files x 250 rows = 50,000 rows |
| Generation time | 0.298 s |
| Ingestion time | 0.956 s (209 files/s, 52,301 rows/s, local storage) |
| Corrupted files blocked | 16 / 200 (8%, seeded classes) |
| Detection precision / recall | 1.0 / 1.0 on seeded classes (TP 16, FP 0, FN 0) |
| Curated rows | 46,000 |
| Backfill restore | 0.207 s, identical curated SHA256 |
| Airflow in Docker | 3/3 tasks SUCCESS, 220 objects in S3 |
| Airflow Web UI | manual run success in 14 s, Grid + Graph views green (http://localhost:8080, sign in with the user configured in `.env`) |
| Tests | 7 passed, 1 skipped (S3 smoke test is opt-in) |

## Words you will meet (glossary)

| Term | What it means, in one breath |
| --- | --- |
| Pipeline / ETL | A program (or chain of programs) that extracts raw data, transforms/checks it, and loads it somewhere clean. "ETL" = Extract, Transform, Load. |
| Vendor file | One CSV file sent by one supplier. Here: one of 200 files for a day, 250 rows each. |
| CSV | Comma-Separated Values: a text file, one header row plus data rows, fields separated by commas. |
| Schema | The agreed shape of a file: exact column names, in order. Our files must start with `txn_id,account_id,amount,currency,value_date`. |
| Partition | One logical slice of data, here one day (`date=2026-01-15`). Partitioning lets you reprocess a single day without touching the others. |
| Object storage / S3 / bucket / key | AWS S3 stores *objects* (files) in named containers called *buckets*, addressed by *keys* (the "path" inside the bucket, e.g. `raw/date=2026-01-15/vendor_a_..._part000.csv`). It is not a folder tree like your disk, even though keys look like paths. |
| LocalStack | A free local emulator of AWS APIs (here: S3). Same boto3 calls, your machine, no cloud bill. |
| Apache Airflow | The standard open-source **orchestrator**: it schedules workflows, runs their steps in order, retries failures, and shows a web UI with run history. |
| DAG | "Directed Acyclic Graph", Airflow's name for one workflow: a set of tasks with dependencies (arrows), no cycles. Our `vendor_ingestion` DAG has 3 tasks in a line. |
| Web UI / Grid view / Graph view | Airflow ships a browser UI (here `http://localhost:8080`). The **Grid view** is a matrix: one row per task, one column per run, each cell coloured by state (green = success), the fastest way to see "did every task pass?". The **Graph view** draws the tasks as boxes with arrows for dependencies (`generate_files >> ingest_and_validate >> publish_quality_report`), the fastest way to see *how they connect*. Same run, two questions. |
| Task / operator | One step of a DAG. `PythonOperator` = "run this Python function". |
| Scheduler / executor | The scheduler decides *when* tasks run; the executor decides *where* (this process, another process, a container…). Demo mode here: SequentialExecutor (one task at a time) on SQLite. |
| Validation | Automated checks on each file before trusting it: header equals the schema, enough rows, no duplicate ids, positive amounts, allowed currencies, dates equal to the partition date. |
| Quarantine | A separate area where rejected files are copied, untouched, with the reasons recorded. Nothing bad silently disappears; nothing bad reaches the curated data. |
| Curated dataset | The cleaned, trusted output: only rows from files that passed every check. |
| Manifest / provenance | A JSON receipt of a run: what was read, what was quarantined and why, output hash, duration. "Provenance" = the audit trail of where data came from. |
| SHA256 hash | A fingerprint of bytes: same content → same hash, any change → completely different hash. Comparing hashes proves two outputs are byte-identical. |
| Idempotent | Running it twice gives the same result as running it once. Our per-date runs are idempotent because outputs are rewritten deterministically from the same raw files. |
| Backfill | Re-running history: rebuilding a past date's partition from its raw inputs, e.g. after a bug fix or an accidental deletion. |
| Seed / deterministic | A seed fixes the random generator's start point, so "random" synthetic data is exactly reproducible, essential for tests and honest benchmarks. |
| Precision / recall | Detection quality. Of the files we flagged, how many were truly corrupted (precision); of the truly corrupted files, how many we caught (recall). TP/FP/FN = true positives / false positives / false negatives. |
| Docker / image / container | Docker packages an app plus its environment into an *image* (a template) and runs it as an isolated *container*. Compose describes several containers so `docker compose up` starts the whole system at once. |
| Virtual environment (venv) | An isolated Python installation inside the project folder, so dependencies here don't pollute (or break) your system Python. |
| pytest / assertion / fixture | pytest is the standard Python test runner. An *assertion* is a check that must hold (`assert x == y`). A *fixture* is reusable setup (here: a fresh temporary storage folder per test). |

## The architecture, and why each piece exists

```
vendors ──CSV files──▶ raw/ ──▶ Airflow DAG ──▶ validate ──┬─▶ curated/ (trusted)
(S3 bucket or          (LocalStack   generate → ingest     └─▶ quarantine/ (rejected + reasons)
 local folder)          or disk)      → report                    │
                                                    manifest (SHA256, counts, timings)
```

- **Airflow** because "run this every day, in this order, and show me what
  happened" is exactly orchestration, and Airflow is the industry standard
  for it (the skill this project demonstrates). Alternatives (cron +
  shell scripts) exist, but give no UI, retries, or run history.
- **Object storage (S3 API)** because raw, curated, quarantine, and
  manifests have different lifetimes and access patterns; one bucket with
  prefixes (`raw/`, `curated/`, `quarantine/`, `manifests/`, `reports/`)
  keeps them apart while staying portable to real AWS.
- **LocalStack instead of real AWS** because the boto3 code path is
  identical, the cost is zero, and nothing leaves the machine.
- **A stdlib-only Python core** (`vendor_pipeline/pipeline.py`) because the
  logic, generate, validate, quarantine, publish, backfill, must be
  unit-testable in seconds without Docker or Airflow running. Airflow is a
  thin scheduling shell over this core; the CLI uses the same functions.
- **Seeded synthetic corruption** because you cannot claim a detector
  works without ground truth: the generator knows exactly which files it
  corrupted and how, so precision/recall are measurable facts, not vibes.

## Prerequisites (what each one is, and why you need it)

1. **Docker Desktop**, runs the Airflow and LocalStack containers. Check:
   `docker ps` should list containers (or nothing) instead of an error.
   If it errors with a pipe/daemon message, start Docker Desktop and wait
   until the whale icon stops animating.
2. **Python 3.12+**, runs the core locally and the tests. Check:
   `python --version`.
3. **Git** (optional), versions the folder. Check: `git --version`.

No cloud account, no paid services, no API keys anywhere in this guide.

## Step 1: Scaffold: look at the tree before writing code

Why scaffold first: a fixed layout means the DAG, the CLI, and the tests
all import the same core module the same way, in Docker and locally.

```
gap-airflow-vendor-data-ingestion-and-quality-pipeline/
├── vendor_pipeline/
│   ├── __init__.py
│   ├── pipeline.py      # storage, generator, validation, ingestion, backfill
│   └── cli.py           # run / backfill commands, JSON manifest out
├── dags/
│   └── vendor_ingestion_dag.py
├── scripts/
│   └── benchmark.py     # timed generation + ingestion + backfill, JSON out
├── tests/
│   └── test_pipeline.py
├── Dockerfile           # apache/airflow:2.10.5 + boto3
├── docker-compose.yml   # airflow + localstack services
├── requirements.txt     # boto3 only (core is stdlib-only)
├── requirements-dev.txt
└── .github/workflows/ci.yml
```

The storage abstraction is the key design decision: `LocalStorage` (disk
paths) and `S3Storage` (boto3) expose the same four verbs ,
`list_keys`, `get_bytes`, `put_bytes`, `delete`, and every function above
them is storage-agnostic. That is why the identical code paths run in
pytest (disk), in the CLI (disk or S3), and inside Airflow (S3/LocalStack).

## Step 2: Generate synthetic vendor files (with known corruption)

Why synthetic: real vendor data is unavailable (and would be sensitive).
Why seeded corruption: detection quality is only measurable against known
ground truth.

`corruption_plan(seed, n_files)` assigns each file a fate with a fixed
random sequence: 92% good, then `bad_schema` (wrong header), `ragged`
(a row with a missing field), `dup_ids` (a repeated transaction id),
`stale_date` (rows dated the previous day), `negative_amount`, weights
2/2/2/1/1, i.e. about 8% corrupted. `generate_partition` writes CSVs to
`raw/date=<day>/…_partNNN.csv` (250 rows each, currencies EUR/USD/GBP/CHF)
and returns the ground-truth map. Same seed → byte-identical files; the
determinism test proves it by generating twice and comparing hashes.

## Step 3: Validate every file before trusting it

Why validate at ingestion, not downstream: a poisoned file discovered by
an analyst looks like a data bug; discovered at the gate it is just a
rejected delivery with a reason.

`validate_csv` checks, per file: exact header (`bad_schema`), at least 100
rows (`too_few_rows`), uniform row width (`ragged_row`), unique `txn_id`
(`duplicate_txn_id`), parseable positive amounts (`invalid_amount`),
currency in the allowed set (`invalid_currency`), and `value_date` equal
to the partition date (`stale_or_future_date`). Reasons are deduplicated
and sorted so manifests are stable and comparable across runs.

## Step 4: Ingest: quarantine, curate, manifest

`run_ingestion` lists the partition's raw files (generating them first if
absent), validates each one, copies failures to `quarantine/date=<day>/`
with their reasons and SHA256, merges good rows into
`curated/date=<day>/records.csv` (sorted by `txn_id`, deduplicated), and
writes `manifests/date=<day>/<run_id>.json` plus `latest.json`: counts,
quarantine details, curated hash, storage backend, duration. Re-running
the same date re-reads the same raw files and rewrites the same curated
bytes, that idempotency is what makes backfills safe.

`backfill_partition` deletes the curated output for one date and replays
ingestion from its raw files. Unaffected partitions are never touched.

Try it locally:

```powershell
python -m venv .venv
.\.venv\Scripts\python.exe -m pip install -r requirements-dev.txt
.\.venv\Scripts\python.exe -m vendor_pipeline.cli run --date 2026-01-15
.\.venv\Scripts\python.exe -m vendor_pipeline.cli backfill --date 2026-01-15
```

Each command prints the manifest JSON. What to verify: `files_total: 200`,
`files_quarantined: 16`, `rows_curated: 46000`, and after backfill the same
`curated_sha256` as the first run.

## Step 5: Tests: prove behavior, don't trust it

Why tests before Docker: they pinpoint logic errors in seconds, with no
containers involved. The suite (`tests/test_pipeline.py`) covers:
deterministic generation (two folders, byte-identical), each corruption
kind being caught by validation, quarantine/curated counts against ground
truth (precision/recall exactly 1.0 on the seeded classes), idempotent
re-runs (same curated hash), backfill restoring the original hash, and an
opt-in S3 round-trip that only runs when `VENDOR_TEST_S3_ENDPOINT` is set.

```powershell
.\.venv\Scripts\python.exe -m pytest tests -q
```

Expected: `7 passed, 1 skipped` (the skip is the S3 smoke test; Step 7
exercises S3 for real through LocalStack).

## Step 6: Benchmark: measure, then quote only what you measured

`scripts/benchmark.py` deletes its scratch folder, generates one partition
(seed 42), times ingestion, scores detection against ground truth, then
times a backfill and checks the hash. Measured on this machine:

```powershell
.\.venv\Scripts\python.exe scripts\benchmark.py
```

Results: generation 0.298 s; ingestion 0.956 s (**209 files/s,
52,301 rows/s**); 16 corrupted files (bad_schema 4, ragged 4, dup_ids 2,
stale_date 2, negative_amount 4) all blocked, TP 16, FP 0, FN 0;
46,000 curated rows; curated SHA256
`af7c9d694991e7a890b43658f8725019941163308af001c874063e09ce3ee346`;
backfill 0.207 s with identical hash.

Honest scope note: precision/recall of 1.0 is measured on the five seeded
corruption classes, which are exactly the classes the validators check.
It proves the checks work; it is not a claim about arbitrary corruption
in real vendor feeds (see Next steps).

## Step 7: Run the real thing: Airflow + LocalStack in Docker

Why Docker here: Airflow's pinned Python/library matrix is painful to
reproduce on a host, and containers make the demo reproducible anywhere.
The compose file defines two services:

- `localstack`, S3 emulator on port 4566, service `s3` only.
- `airflow`, image built from `apache/airflow:2.10.5` + boto3, mounting
  `./dags`, `./vendor_pipeline`, and `./data`; environment points it at
  SQLite + SequentialExecutor (correct pairing: SQLite does not support
  LocalExecutor), `VENDOR_STORAGE=s3`, bucket `vendor-raw`, endpoint
  `http://localstack:4566`, dummy AWS credentials that LocalStack accepts.

```powershell
docker compose build airflow
docker compose up -d localstack
docker compose exec -T localstack awslocal s3 mb s3://vendor-raw
docker compose run --rm airflow bash -c "airflow db migrate && airflow tasks test vendor_ingestion generate_files 2026-01-15 && airflow tasks test vendor_ingestion ingest_and_validate 2026-01-15 && airflow tasks test vendor_ingestion publish_quality_report 2026-01-15"
docker compose exec -T localstack awslocal s3 ls --recursive s3://vendor-raw
```

`airflow tasks test` runs one task immediately without the scheduler ,
perfect for verifying a DAG by hand. Verified result: all three tasks
SUCCESS; the report task printed 16 quarantined files with reasons
(bad_schema, duplicate_txn_id, invalid_amount, ragged_row,
stale_or_future_date) and 46,000 curated rows. The bucket held **220
objects** = 200 raw + 16 quarantine + 1 curated + 2 manifests + 1 report.

Now run it the way Airflow is meant to be watched, in the browser. The
long-lived mode below starts LocalStack, the scheduler (decides *when*
tasks run), and the webserver (the visual UI), and creates the admin login user from `AIRFLOW_ADMIN_USERNAME` and `AIRFLOW_ADMIN_PASSWORD`
in your local `.env` when both are set.
This is the mode to use when you want to *see* the pipeline, not just test
individual tasks:

```powershell
docker compose up -d
```

Open http://localhost:8080, sign in with the user configured in `.env`, and click the
`vendor_ingestion` DAG. You get two complementary views of the same run:

- **Grid view** (the DAG page you land on): rows = tasks
  (`generate_files`, `ingest_and_validate`, `publish_quality_report`),
  columns = runs, cells coloured by state. Green squares = success.
  This answers *"did everything pass, and how long did it take?"* ,
  the Details panel also summarises total runs, run duration, and task
  count.
- **Graph view** (the `Graph` tab): the three tasks as boxes joined by
  arrows (`generate_files >> ingest_and_validate >> publish_quality_report`),
  each box labelled with its state and operator type, green-bordered when
  successful. This answers *"how do the steps connect, and where did a
  failure stop the chain?"* Clicking a task box opens its Details, Logs,
  and XCom tabs for that exact run.

To start a run visually, press the blue play (Trigger) button at the top
right of the DAG page. In the trigger form you can set the run conf
`{"logical_date": "2026-01-15"}` so the pipeline processes that partition
date; with no conf it uses the run's own date. Verified on this build: a
manual UI/API-triggered run (`manual__2026-12-17T16:31:39+00:00`)
finished **success** in 14 seconds with all three tasks green in both
Grid and Graph views, and the bucket again held 220 objects including
`reports/date=2026-01-15/quality_report.json`. Headless `tasks test`
proves the *logic*; the UI run proves the *orchestration*, scheduler,
webserver, and DAG wiring together, which is the whole point of Airflow.

## Step 8: Common errors and fixes

- **`docker ps` cannot connect to the daemon**, Docker Desktop is not
  running. Start it and wait for the engine to be ready, then retry.
- **`airflow db migrate` complains SQLite cannot be used with the
  LocalExecutor**, correct: pair SQLite with SequentialExecutor (as in
  the compose file), or use Postgres for real deployments.
- **`NoSuchBucket` from S3 calls**, create the bucket first:
  `docker compose exec -T localstack awslocal s3 mb s3://vendor-raw`.
- **Task fails to import `vendor_pipeline`**, the package must be on
  `PYTHONPATH` (compose sets `PYTHONPATH=/opt/airflow` and mounts the
  folder); locally, run commands from the repo root.
- **Port 4566 or 8080 already in use**, stop the conflicting service or
  change the host side of the port mapping in `docker-compose.yml`.
- **1 test skipped**, expected by design: `test_s3_roundtrip` is opt-in
  and only runs when `VENDOR_TEST_S3_ENDPOINT` is set; the Docker run in
  Step 7 covers the S3 path.
- **Login to http://localhost:8080 fails**, the admin user is created by
  the container startup command only when `AIRFLOW_ADMIN_USERNAME` and
  `AIRFLOW_ADMIN_PASSWORD` are set in your local `.env` (creation is
  skipped otherwise, and ignored if the user already exists). Check with
  `docker compose exec -T airflow airflow users list`; if your configured
  user is missing, set both variables in `.env` and recreate the service
  (`docker compose up -d airflow`) so the startup command runs again.
- **REST API returns 401 Unauthorized**, the API needs the basic-auth
  backend in addition to the browser-session backend:
  `AIRFLOW__API__AUTH_BACKENDS: airflow.api.auth.backend.session,airflow.api.auth.backend.basic_auth`
  (already set in the compose file; on Windows prefer a JSON file body
  with `curl.exe -d @file.json` over inline JSON, which PowerShell quoting
  tends to mangle).
- **Deprecation warning about `sql_alchemy_conn`**, in Airflow 2.10 the
  key moved from `[core]` to `[database]`; this compose file uses
  `AIRFLOW__DATABASE__SQL_ALCHEMY_CONN`. The warning is harmless but the
  new key is the correct one.

## Measured results summary

| Metric | Measured |
| --- | --- |
| Partition size | 200 files x 250 rows = 50,000 rows |
| Generation time | 0.298 s |
| Ingestion time | 0.956 s (209 files/s, 52,301 rows/s) |
| Corrupted files blocked | 16 / 200 (8%, seeded classes) |
| Detection precision / recall | 1.0 / 1.0 on seeded classes (TP 16, FP 0, FN 0) |
| Curated rows | 46,000 |
| Backfill restore | 0.207 s, identical curated SHA256 |
| Airflow tasks test (Docker) | 3/3 tasks SUCCESS, 220 S3 objects |
| Airflow Web UI (manual run) | success in 14 s, 3/3 tasks green in Grid + Graph views, 220 S3 objects |
| Tests | 7 passed, 1 skipped (S3 smoke, opt-in) |

## Next steps and honest gaps

- Push the repository to GitHub so the included Actions workflow
  (pytest + benchmark smoke) runs publicly.
- Point `VENDOR_STORAGE=s3` at a real AWS bucket, the boto3 path is
  identical to the LocalStack one verified here, and move Airflow to
  Postgres + a scalable executor for concurrent execution.
- Late-arriving files: today a stale-dated file is quarantined (safe
  default). A reopening policy per partition is the natural next feature.
- Distributional drift checks (amount distributions, volume anomalies)
  would extend detection beyond the five seeded corruption classes.

---

## Implementation Walkthrough: Module by Module

This section maps the codebase in dependency order: each layer depends
only on the layers before it, and each module closes with a verification
checkpoint (command + expected output). Reproduce the modules in order
and run each checkpoint before moving on; a failed checkpoint localizes
the problem to the module just written.

### How everything connects (call / data flow map)

```
make_storage ──▶ LocalStorage ─┐
               └▶ S3Storage ───┤ (same 4 verbs: list_keys, get_bytes,
                               │  put_bytes, delete)
corruption_plan ─┐             │
                 ▼             ▼
generate_partition ──▶ storage.put_bytes(raw files)
validate_csv(bytes, date) ──▶ (ok, reasons, rows)
run_ingestion(storage, date, …)
    ├─ list_keys(raw prefix)          (generate_partition if empty)
    ├─ validate_csv per file
    ├─ put_bytes(quarantine/…)        (bad files, untouched bytes)
    ├─ put_bytes(curated/…records.csv) (good rows, deduped, sorted)
    └─ put_bytes(manifests/…)          (counts, hashes, reasons, duration)
backfill_partition ──▶ delete(curated) + run_ingestion
evaluate_detection(quarantined, ground_truth) ──▶ precision/recall
cli.main ──▶ make_storage + run_ingestion/backfill_partition + evaluate_detection
DAG tasks ──▶ _storage() from env vars + the same core functions
benchmark  ──▶ generate_partition + run_ingestion + backfill_partition
tests      ──▶ public core functions only (black-box, no internals)
```

Read the arrows before coding: `run_ingestion` is the only function that
coordinates everything; the CLI, the DAG, and the benchmark are three thin
shells over it. That separation is why the same measured numbers appear in
every entry point.

### R1: Scaffold, constants, and the storage layer

**Why first:** every other function talks to storage. Deciding the
interface (four verbs over byte blobs addressed by string keys) before any
business logic is the decision that makes LocalStack, real S3, and plain
disk interchangeable later.

Create the folder tree from Step 1, an empty `vendor_pipeline/__init__.py`,
and start `pipeline.py` with the constants every later step shares:

```python
HEADER = ["txn_id", "account_id", "amount", "currency", "value_date"]
CURRENCIES = ["EUR", "USD", "GBP", "CHF"]
VENDORS = ["vendor_a", "vendor_b", "vendor_c"]
CORRUPTION_KINDS = ["bad_schema", "ragged", "dup_ids", "stale_date", "negative_amount"]
MIN_ROWS_PER_FILE = 100
```

Why module-level constants: the schema is a contract shared by the
generator (writer), the validator (reader), and the curated publisher ,
one definition, three consumers, no stringly-typed drift.

Now the two storage backends. They must expose identical methods with
identical semantics; only the transport differs:

```python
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
```

Key decisions to notice: keys are *relative* paths normalized to `/`
separators (so manifests look identical on Windows and Linux);
`list_keys` returns **sorted** keys (determinism is a feature: every
downstream consumer can rely on stable ordering); `put_bytes` creates
parent directories (the S3 equivalent is "prefixes are free").

```python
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
```

Why the lazy `import boto3` inside `__init__`: the local backend and the
whole test suite must work on a bare stdlib install; boto3 is only loaded
when S3 is actually selected. Why a paginator: S3 lists at most 1,000 keys
per call, so `list_objects_v2` without pagination silently truncates big
partitions. `make_storage` is the single factory the CLI and DAG call ,
one place decides local-vs-S3.

**Checkpoint R1:**

```powershell
.\.venv\Scripts\python.exe -c "from vendor_pipeline.pipeline import LocalStorage; s=LocalStorage('data-smoke'); s.put_bytes('raw/x.csv', b'a,b\n1,2\n'); print(s.list_keys('raw/'), s.get_bytes('raw/x.csv'))"
```

Expected: `['raw/x.csv'] b'a,b\n1,2\n'`.

### R2: The synthetic generator and its corruption plan

**Why this exists:** without known-bad inputs, "detection works" is an
opinion. The generator is a *measurement instrument*, so it is written
before the validator it will test.

```python
def corruption_plan(seed: int, n_files: int) -> list[str | None]:
    """Deterministic per-file corruption assignment (None = good file)."""
    rng = random.Random(seed)
    return rng.choices(
        [None, *CORRUPTION_KINDS], weights=[92, 2, 2, 2, 1, 1], k=n_files
    )


def _previous_day(logical_date: str) -> str:
    return (date.fromisoformat(logical_date) - timedelta(days=1)).isoformat()
```

Notice the plan depends **only on (seed, n_files)**, not on rows per file
or row content. That separation is deliberate: changing file sizes later
never changes which files are corrupted, so benchmarks stay comparable.
Weights 92/2/2/2/1/1 give roughly 8% corruption, split across the five
classes the validators must catch.

```python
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
```

Decisions to notice: a *second* RNG (`seed ^ 0x5EED`) generates row
content, keeping the corruption plan independent of it; corruption is
injected at fixed row positions (row 10, first 5 rows) so failures are
reproducible and debuggable; `io.StringIO` + `csv.writer` builds the file
in memory, files are small, and one `put_bytes` per file matches how the
S3 backend will be used later. The returned `ground_truth` dict is the
answer key every later evaluation is scored against.

**Checkpoint R2:** generate a small partition into `LocalStorage` and
print the plan counts; with seed 42 and 200 files you must see
bad_schema 4, ragged 4, dup_ids 2, stale_date 2, negative_amount 4
(16 corrupted), and 200 keys under `raw/date=2026-01-15/`.

### R3: Validation: one function, one reason vocabulary

**Why a pure function of bytes:** validation must be testable without
storage, and reusable on files from disk, S3, or Airflow. It returns
`(ok, reasons, rows)`, reasons are a stable, sorted vocabulary because
they end up recorded in manifests and compared across runs.

```python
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
```

Read it as a funnel: decode (binary garbage dies here) → header/schema →
volume sanity → per-row checks. Three details matter. First, **all**
reasons are collected instead of failing fast: a manifest that says only
"bad" is useless for triage, one that lists every violation is actionable.
Second, `continue` after a ragged row: unpacking a 4-field row into 5
names would crash, and a malformed row has no trustworthy fields anyway.
Third, the freshly parsed rows are returned even for bad files, the
ingestion step later recounts quarantined rows from this return value
instead of re-reading files (see R5 for the one place it re-reads anyway).

**Checkpoint R3:** feed `validate_csv` the five corrupted files from R2
(each must return `ok=False` with its reason) and one good file
(`ok=True`, 250 rows).

### R4: Scoring detection: precision/recall against ground truth

```python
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
        "tp": tp, "fp": fp, "fn": fn,
        "precision": round(precision, 4), "recall": round(recall, 4),
    }
```

Why sets: quarantined keys and corrupted keys are both sets of object
keys; TP/FP/FN fall out of one intersection and two differences, no
loops, no ambiguity about double counting. The `else 1.0` guards define
the vacuous cases (nothing flagged / nothing corrupted) as perfect
scores instead of crashing on division by zero; the R2 checkpoint above
shows the real run is TP 16, FP 0, FN 0.

### R5: Ingestion: connect generator, validator, storage, manifest

This is the coordinator. Read it as seven numbered phases; each phase's
output is the next phase's input, and the only side effects are
`put_bytes` calls on the storage abstraction.

```python
def _sha256(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def run_ingestion(
    storage,
    logical_date: str,
    seed: int = 42,
    n_files: int = 200,
    rows_per_file: int = 250,
) -> dict:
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
    # ... manifest assembly (counts below), then:
    manifest_bytes = json.dumps(manifest, indent=2, sort_keys=True).encode("utf-8")
    storage.put_bytes(f"manifests/date={logical_date}/{run_id}.json", manifest_bytes)
    storage.put_bytes(f"manifests/date={logical_date}/latest.json", manifest_bytes)
    return manifest
```

Why each phase exists:

1. **Generate-if-absent** makes the function self-contained for demos
   *and* safe to re-run in production-like settings: existing raw files
   are never regenerated or overwritten.
2. **Validate-or-quarantine per file** keeps bad bytes out of curated
   output while preserving them verbatim (evidence for the vendor) with
   reasons and hash.
3. **Global dedupe by `txn_id` with `setdefault`** (first writer wins)
   plus **sorted output** makes the curated file byte-deterministic ,
   which is exactly what makes the SHA256 in the manifest meaningful and
   backfills verifiable.
4. **Manifest last** (after curated is written) means a crashed run never
   leaves a "latest" pointer describing output that does not exist.
   The manifest's `duplicates_dropped` is computed as
   `rows_total, quarantined_rows, rows_curated`; quarantined rows are
   recounted by re-validating quarantined files because `run_ingestion`
   deliberately does not retain per-file row lists for bad files
   (memory stays flat; the recount is one extra pass over ≤8% of files).

The manifest fields to internalize: `files_total/_curated/_quarantined`,
`rows_total/_curated`, `duplicates_dropped`, per-file quarantine reasons
and hashes, `curated_sha256`, `duration_seconds`, `generated` flag.

**Checkpoint R5:** run one partition into `LocalStorage` and check
184 curated / 16 quarantined files, 46,000 curated rows, and that a
second run returns the same `curated_sha256` (idempotency).

### R6: Backfill: delete one output, replay one date

```python
def backfill_partition(storage, logical_date, seed=42, n_files=200, rows_per_file=250) -> dict:
    """Restore one date partition from its raw files (replayable backfill)."""
    started = time.perf_counter()
    storage.delete(f"curated/date={logical_date}/records.csv")
    manifest = run_ingestion(storage, logical_date, seed, n_files, rows_per_file)
    manifest["backfill_seconds"] = round(time.perf_counter() - started, 3)
    return manifest
```

Why delete first: if the replay crashed halfway, an absent curated file
is an honest signal; a stale one would masquerade as success. Why it is
safe: raw files are immutable inputs and `run_ingestion` is
deterministic, so the rebuilt partition is byte-identical, the benchmark
asserts hash equality, and the measured restore took 0.207 s.

### R7: The CLI: a thin shell that only wires arguments to core calls

```python
def _storage(args):
    return make_storage(
        args.storage,
        args.bucket if args.storage == "s3" else args.data_dir,
        endpoint_url=args.endpoint_url or None,
        region=args.region,
    )
```

`main()` builds two subcommands (`run`, `backfill`) sharing one argument
block (loop over both names), parses, picks the core function, then ,
importantly, reconstructs ground truth by re-deriving
`corruption_plan(seed, files)` and zipping it with the *sorted* raw keys,
scores detection, injects it into the printed manifest, and prints JSON.
Notice the design rule: **the CLI contains zero business logic**; it only
maps flags → storage + function call → printed JSON. That is why the DAG
and the benchmark can reuse the core without the CLI existing at all.

**Checkpoint R7:** `python -m vendor_pipeline.cli run --date 2026-01-15`
prints the manifest including `"detection": {"precision": 1.0, "recall": 1.0, ...}`.

### R8: Tests: each test is a claim about one function

Write tests *after* the core exists, one per guarantee from R2, R6; the
suite uses only the public API (black-box), with `tmp_path` fixtures so
tests never share state:

- `test_generation_is_deterministic`, same seed, two folders, identical bytes.
- `test_validate_catches_each_corruption_kind`, every seeded kind is
  rejected; a good file passes with 250 rows.
- `test_validate_rejects_bad_header_and_short_file`, pins the exact
  reason vocabulary (`bad_schema`, `too_few_rows`).
- `test_run_ingestion_quarantines_and_publishes`, counts, curated rows,
  precision/recall 1.0, object layout (curated/quarantine/manifests).
- `test_run_is_idempotent_per_partition`, same SHA256 on re-run.
- `test_backfill_restores_partition_hash`, delete + replay ⇒ same hash.
- `test_corruption_plan_shape`, plan length and a sane corruption count
  (guards the weights against accidental edits).
- `test_s3_roundtrip`, skipped unless `VENDOR_TEST_S3_ENDPOINT` is set;
  put/get/delete against LocalStack or AWS.

**Checkpoint R8:** `pytest tests -q` → `7 passed, 1 skipped`.

### R9: Benchmark: turning the core into quotable numbers

`scripts/benchmark.py` is deliberately boring: wipe `data-benchmark/`,
time generation, time `run_ingestion`, score detection against the
generator's ground-truth return value, time `backfill_partition`, verify
hash equality, print one JSON object. Boring is the point, a benchmark
you cannot eyeball line-by-line is a benchmark nobody should quote. The
numbers it printed are the table above (0.298 s generation,
0.956 s ingestion, 0.207 s backfill, TP 16 / FP 0 / FN 0).

### R10: The Airflow DAG: scheduling shell over the same core

```python
def _storage():
    kind = os.environ.get("VENDOR_STORAGE", "local")
    target = (
        os.environ.get("VENDOR_S3_BUCKET", "vendor-raw")
        if kind == "s3"
        else os.environ.get("VENDOR_DATA_DIR", "/opt/airflow/data")
    )
    return make_storage(kind, target,
                        endpoint_url=os.environ.get("AWS_ENDPOINT_URL") or None,
                        region=os.environ.get("AWS_DEFAULT_REGION", "us-east-1"))


def _logical_date(context) -> str:
    conf = context.get("dag_run").conf if context.get("dag_run") else None
    if conf and conf.get("logical_date"):
        return conf["logical_date"]
    return context["logical_date"].date().isoformat()
```

Two helpers carry all the Airflow-specific knowledge. `_storage` reads
configuration from environment because containers are configured by env,
not code edits. `_logical_date` prefers an explicit `logical_date` in the
trigger conf (that is what makes manual backfills addressable) and falls
back to the run's logical date, the date a scheduled run is *for*, which
is not necessarily today.

The three tasks are one-liners over the core: `generate_files` (skips if
the partition exists, same generate-if-absent rule as R5),
`ingest_and_validate` (returns the manifest, printed as a summary), and
`publish_quality_report` (reads `latest.json`, rewrites it as a small
human-facing report with an `alert` string when anything was quarantined).
Wiring is the idiomatic `generate >> ingest >> report`, and the DAG uses
`schedule=None, catchup=False` because this demo is triggered/backfilled
manually; a production daily schedule is a one-line change once the
partition convention is stable.

**Checkpoint R10:** the Docker `tasks test` chain from Step 7, three
SUCCESS tasks, report printed, 220 objects in the bucket; then the visual
proof: `docker compose up -d`, log in at http://localhost:8080 with the
user configured in `.env`, trigger `vendor_ingestion`, and confirm the run is
green in both Grid view (task × run matrix) and Graph view (three boxes,
two arrows).

### R11: Docker files, line by line

`Dockerfile` (3 meaningful lines): pin `apache/airflow:2.10.5` (reproducible
Python/library matrix instead of whatever `latest` becomes), switch to the
unprivileged `airflow` user (containers should not run as root), add only
`boto3`, the one dependency the core needs for S3.

`docker-compose.yml`, service by service:

- `localstack`, image pinned, `SERVICES=s3` (only what we use starts),
  `DEFAULT_REGION=us-east-1` (must match the client's region), host port
  4566, and a healthcheck against `/_localstack/health` so dependent
  steps can wait for readiness instead of guessing.
- `airflow`, `SequentialExecutor` + SQLite (`AIRFLOW__DATABASE__SQL_ALCHEMY_CONN`,
  the 2.10-correct key; the valid pairing for a single-node demo ,
  Postgres + Celery/Kubernetes executors are the production upgrade path),
  examples off (faster, cleaner UI),
  `DAGS_ARE_PAUSED_AT_CREATION=false` (our DAG is triggerable immediately),
  `AIRFLOW__API__AUTH_BACKENDS=...session,...basic_auth` (session for the
  browser UI login, basic_auth so the REST API can trigger runs with the
  the same configured user), `PYTHONPATH=/opt/airflow` (so `vendor_pipeline`
  imports resolve), volumes mounting `dags/`, `vendor_pipeline/`, and
  `data/` (code is bind-mounted for development; data persists on the
  host), port 8080 for the web UI, and `VENDOR_STORAGE=s3` +
  `AWS_ENDPOINT_URL=http://localstack:4566`; AWS credentials come from
  your `.env` (any local-only values LocalStack accepts).
- Default command `airflow db migrate; if [ -n "$AIRFLOW_ADMIN_USERNAME" ] && [ -n "$AIRFLOW_ADMIN_PASSWORD" ]; then airflow users create ... || true; fi; airflow webserver & airflow scheduler`,
  migrate first (schema), create the configured UI user when both env
  variables are set (ignored if it already exists), then serve + schedule
  in background/foreground.

### Final checklist: the whole program, in writing order

1. Constants (schema, currencies, vendors, corruption kinds, row floor).
2. `LocalStorage`, `S3Storage`, `make_storage`, checkpoint: put/get/list round-trip.
3. `corruption_plan`, `_previous_day`, `generate_partition`, checkpoint: 200 keys, 16 corrupted at seed 42.
4. `validate_csv`, checkpoint: every seeded kind rejected, good file passes.
5. `evaluate_detection`, `_sha256`, checkpoint: TP/FP/FN on R2's output.
6. `run_ingestion` (generate-if-absent → validate → quarantine → curated → manifest), checkpoint: 184/16 files, 46,000 rows, stable hash on re-run.
7. `backfill_partition`, checkpoint: identical hash after delete + replay.
8. `cli.py` (`run`/`backfill`, detection printed), checkpoint: manifest JSON with precision/recall 1.0.
9. `tests/test_pipeline.py`, checkpoint: 7 passed by default, 1 opt-in S3 test skipped (no endpoint set).
10. `scripts/benchmark.py`, checkpoint: one JSON object with the numbers above.
11. `dags/vendor_ingestion_dag.py`, checkpoint: `tasks test` ×3 SUCCESS in Docker, plus a triggered run that is green in the Web UI Grid and Graph views.
12. `Dockerfile` + `docker-compose.yml`, checkpoint: 220 objects in `vendor-raw`, report readable in S3, UI login with the user configured in `.env` works at http://localhost:8080.

If you can tick every box from an empty folder, you don't just have this
pipeline, you understand it well enough to change it, which is the whole
point of this guide.
