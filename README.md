# Airflow Vendor Data Ingestion and Quality Pipeline

Synthetic vendor files land in S3-compatible storage daily. An Apache
Airflow DAG validates every file, quarantines corrupted files with
reasons, and publishes one curated dataset per date partition with a
provenance manifest.

Status: under active development.
