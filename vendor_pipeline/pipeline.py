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


