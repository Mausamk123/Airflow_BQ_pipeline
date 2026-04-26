"""
Local CSV → BigQuery ETL Pipeline (Airflow SDK style)
======================================================
Reads employees.csv from your Downloads folder (mounted into the container),
creates the BigQuery dataset/table if they don't exist,
and upserts records using a MERGE statement.

Volume mounts required in docker-compose.yml:
  - ~/Downloads:/opt/airflow/local_downloads:ro
"""

import csv
import logging
import os
from pathlib import Path
from typing import Optional

from airflow.sdk import dag, task

log = logging.getLogger(__name__)

# ─── Configuration ─────────────────────────────────────────────────────────────
GCP_PROJECT       = "happy-471710"   # ← CHANGE ME
BQ_DATASET        = "test"
BQ_TABLE          = "employees"
SA_KEY_PATH       = os.getenv("GOOGLE_APPLICATION_CREDENTIALS", "/opt/airflow/secrets/gcp-sa-key.json")
LOCAL_CSV_PATH    = "/opt/airflow/local_downloads/employees.csv"
MERGE_KEY_COLUMNS = ["employee_id"]

FULL_TARGET_TABLE  = f"{GCP_PROJECT}.{BQ_DATASET}.{BQ_TABLE}"
FULL_STAGING_TABLE = f"{GCP_PROJECT}.{BQ_DATASET}.{BQ_TABLE}_staging"

BQ_SCHEMA_SPEC = [
    ("employee_id", "STRING", "REQUIRED"),
    ("first_name", "STRING", "NULLABLE"),
    ("last_name", "STRING", "NULLABLE"),
    ("email", "STRING", "NULLABLE"),
    ("department", "STRING", "NULLABLE"),
    ("job_title", "STRING", "NULLABLE"),
    ("salary", "FLOAT64", "NULLABLE"),
    ("hire_date", "DATE", "NULLABLE"),
    ("status", "STRING", "NULLABLE"),
]


# ─── Helper ────────────────────────────────────────────────────────────────────
def _build_bq_schema():
    from google.cloud import bigquery

    return [bigquery.SchemaField(name, field_type, mode=mode) for name, field_type, mode in BQ_SCHEMA_SPEC]


def _resolve_sa_key_path() -> Optional[Path]:
    # Prefer explicit path first (either default or GOOGLE_APPLICATION_CREDENTIALS).
    explicit = Path(SA_KEY_PATH)
    if explicit.exists():
        return explicit

    # Fallback: auto-detect a single JSON key in the mounted secrets directory.
    secrets_dir = Path("/opt/airflow/secrets")
    if secrets_dir.exists():
        json_keys = [p for p in secrets_dir.glob("*.json") if p.is_file()]
        if len(json_keys) == 1:
            return json_keys[0]

    return None


def _get_bq_client():
    from google.cloud import bigquery

    key_path = _resolve_sa_key_path()
    if key_path:
        from google.oauth2 import service_account

        creds = service_account.Credentials.from_service_account_file(
            str(key_path),
            scopes=["https://www.googleapis.com/auth/cloud-platform"],
        )
        return bigquery.Client(project=GCP_PROJECT, credentials=creds)

    adc_path = os.getenv("GOOGLE_APPLICATION_CREDENTIALS")
    if adc_path and Path(adc_path).exists():
        return bigquery.Client(project=GCP_PROJECT)

    discovered_keys = [str(p) for p in Path("/opt/airflow/secrets").glob("*.json")] if Path("/opt/airflow/secrets").exists() else []
    raise FileNotFoundError(
        f"GCP credentials not found.\n"
        f"Expected service account key at: {SA_KEY_PATH}\n"
        f"or GOOGLE_APPLICATION_CREDENTIALS to point to a valid file.\n"
        f"Place your key at ./secrets/gcp-sa-key.json and mount ./secrets:/opt/airflow/secrets:ro.\n"
        f"Discovered json files in /opt/airflow/secrets: {discovered_keys or 'none'}"
    )


# ─── DAG ───────────────────────────────────────────────────────────────────────
@dag(
    dag_id="local_csv_to_bq_employees",
    description="Load employees.csv from Downloads → BigQuery (test.employees) with upsert",
    schedule=None,           # manual trigger; change to "@daily" if needed
    catchup=False,
    max_active_runs=1,
    tags=["etl", "local", "bigquery", "employees"],
)
def local_csv_to_bq_employees():

    @task.python
    def validate_csv():
        path = Path(LOCAL_CSV_PATH)
        if not path.exists():
            raise FileNotFoundError(
                f"CSV not found at {LOCAL_CSV_PATH}.\n"
                "Ensure employees.csv is in Downloads and the volume is mounted:\n"
                "  ~/Downloads:/opt/airflow/local_downloads:ro"
            )
        with open(path, newline="", encoding="utf-8") as f:
            rows = list(csv.DictReader(f))

        if not rows:
            raise ValueError("CSV file is empty.")

        log.info("✅ CSV validated — %d rows found at %s", len(rows), LOCAL_CSV_PATH)
        return len(rows)


    @task.python
    def ensure_bq_resources():
        from google.cloud import bigquery

        client = _get_bq_client()
        schema = _build_bq_schema()

        # Create dataset if not exists
        dataset_ref = bigquery.Dataset(f"{GCP_PROJECT}.{BQ_DATASET}")
        dataset_ref.location = "US"
        client.create_dataset(dataset_ref, exists_ok=True)
        log.info("✅ Dataset ready: %s.%s", GCP_PROJECT, BQ_DATASET)

        # Create target table if not exists
        table_ref = bigquery.Table(FULL_TARGET_TABLE, schema=schema)
        client.create_table(table_ref, exists_ok=True)
        log.info("✅ Target table ready: %s", FULL_TARGET_TABLE)


    @task.python
    def load_csv_to_staging():
        from google.cloud import bigquery

        client = _get_bq_client()
        schema = _build_bq_schema()

        with open(LOCAL_CSV_PATH, newline="", encoding="utf-8") as f:
            rows = list(csv.DictReader(f))

        # Cast types to match schema
        for row in rows:
            row["salary"]    = float(row["salary"])  if row.get("salary")    else None
            row["hire_date"] = row["hire_date"]       if row.get("hire_date") else None

        # Drop & recreate staging table (clean slate each run)
        client.delete_table(FULL_STAGING_TABLE, not_found_ok=True)
        client.create_table(bigquery.Table(FULL_STAGING_TABLE, schema=schema))
        log.info("Staging table created: %s", FULL_STAGING_TABLE)

        # Use a batch load job (not streaming insert) so it works in free-tier/sandbox projects.
        load_config = bigquery.LoadJobConfig(
            schema=schema,
            write_disposition=bigquery.WriteDisposition.WRITE_TRUNCATE,
            source_format=bigquery.SourceFormat.NEWLINE_DELIMITED_JSON,
        )
        load_job = client.load_table_from_json(rows, FULL_STAGING_TABLE, job_config=load_config)
        load_job.result()

        log.info("✅ Loaded %d rows into staging", len(rows))


    @task.python
    def merge_staging_to_target():
        client = _get_bq_client()

        all_cols = [name for name, _, _ in BQ_SCHEMA_SPEC]
        select_cols = ", ".join(all_cols)
        partition_by = ", ".join(MERGE_KEY_COLUMNS)

        # Sandbox/free-tier projects block DML (MERGE/UPDATE/DELETE).
        # Do an upsert-equivalent rebuild using DDL + query instead:
        # 1) union existing target + staging, 2) keep staging row on key collision.
        rebuild_sql = f"""
CREATE OR REPLACE TABLE `{FULL_TARGET_TABLE}` AS
WITH unioned AS (
  SELECT {select_cols}, 2 AS source_priority FROM `{FULL_TARGET_TABLE}`
  UNION ALL
  SELECT {select_cols}, 1 AS source_priority FROM `{FULL_STAGING_TABLE}`
),
ranked AS (
  SELECT
    {select_cols},
    ROW_NUMBER() OVER (
      PARTITION BY {partition_by}
      ORDER BY source_priority
    ) AS rn
  FROM unioned
)
SELECT {select_cols}
FROM ranked
WHERE rn = 1
"""
        log.info("Running target table rebuild SQL:\n%s", rebuild_sql)
        job = client.query(rebuild_sql)
        job.result()
        log.info("✅ Target rebuilt with staging updates applied")


    @task.python
    def drop_staging():
        client = _get_bq_client()
        client.delete_table(FULL_STAGING_TABLE, not_found_ok=True)
        log.info("✅ Staging table dropped: %s", FULL_STAGING_TABLE)


    # ─── Pipeline wiring ───────────────────────────────────────────────────────
    validated      = validate_csv()
    bq_ready       = ensure_bq_resources()
    staging_loaded = load_csv_to_staging()
    merged         = merge_staging_to_target()
    # cleaned        = drop_staging()

    validated >> bq_ready >> staging_loaded >> merged 


local_csv_to_bq_employees()
