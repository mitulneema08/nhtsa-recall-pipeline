"""Weekly ingestion of NHTSA's flat files (consumer complaints and recalls) into BigQuery.

Two independent TaskGroups run in parallel:

complaints: validate_dictionary -> download_to_bronze -> repack_gzip -> load_raw_complaints -> check_row_count
recalls:    validate_dictionary -> download_{pre,post}_2010 -> repack_{pre,post}_2010 -> load_raw_recalls_flat
            -> check_row_count

When both groups pass, dbt_build_flat runs `dbt build --select tag:flat_weekly` (the seeds, stg_complaints,
stg_recalls_flat and their tests). The daily nhtsa_recall_ingestion DAG excludes that tag from its dbt run.

Bronze: gs://<bucket>/nhtsa_flat/{complaints,recalls}/<data_interval_end>/ holds the data dictionary, the
original zip(s) and the gzip re-pack(s). Objects under nhtsa_flat/ expire after 30 days (Terraform).
Silver: nhtsa_silver.raw_complaints and nhtsa_silver.raw_recalls_flat (all STRING, WRITE_TRUNCATE).
"""
from __future__ import annotations

import gzip
import logging
import re
import zipfile
from datetime import datetime, timedelta

import requests
from airflow.decorators import dag, task
from airflow.operators.bash import BashOperator
from airflow.providers.google.cloud.hooks.bigquery import BigQueryHook
from airflow.providers.google.cloud.hooks.gcs import GCSHook
from airflow.providers.google.cloud.transfers.gcs_to_bigquery import GCSToBigQueryOperator
from airflow.utils.task_group import TaskGroup

log = logging.getLogger(__name__)

BUCKET_NAME = "nhtsa-recall-pipeline-bronze"
PROJECT_ID = "nhtsa-recall-pipeline"
GCP_CONN_ID = "google_cloud_default"
BQ_LOCATION = "us-central1"
DBT_PROJECT_DIR = "/opt/airflow/dbt_project"
CHUNK_SIZE = 8 * 1024 * 1024
# Snapshot folders are keyed on the run's data-interval end (the date the weekly run covers up to).
SNAPSHOT = "{{ data_interval_end | ds }}"

CMPL_BASE_URL = "https://static.nhtsa.gov/odi/ffdd/cmpl"
CMPL_PREFIX = f"nhtsa_flat/complaints/{SNAPSHOT}"
RCL_BASE_URL = "https://static.nhtsa.gov/odi/ffdd/rcl"
RCL_PREFIX = f"nhtsa_flat/recalls/{SNAPSHOT}"
RCL_FILES = {"pre_2010": "FLAT_RCL_PRE_2010", "post_2010": "FLAT_RCL_POST_2010"}

# Field names from the NHTSA data dictionaries. validate_dictionary fails the run if NHTSA changes a
# dictionary, so the raw tables' shape never changes silently.
# CMPL.txt: 51 fields, last updated April 30, 2026.
CMPL_COLUMNS = [
    "CMPLID", "ODINO", "MFR_NAME", "MAKETXT", "MODELTXT", "YEARTXT", "CRASH", "FAILDATE", "FIRE",
    "INJURED", "DEATHS", "COMPDESC", "CITY", "STATE", "VIN", "DATEA", "LDATE", "MILES", "OCCURENCES",
    "CDESCR", "CMPL_TYPE", "POLICE_RPT_YN", "PURCH_DT", "ORIG_OWNER_YN", "ANTI_BRAKES_YN",
    "CRUISE_CONT_YN", "NUM_CYLS", "DRIVE_TRAIN", "FUEL_SYS", "FUEL_TYPE", "TRANS_TYPE", "VEH_SPEED",
    "DOT", "TIRE_SIZE", "LOC_OF_TIRE", "TIRE_FAIL_TYPE", "ORIG_EQUIP_YN", "MANUF_DT", "SEAT_TYPE",
    "RESTRAINT_TYPE", "DEALER_NAME", "DEALER_TEL", "DEALER_CITY", "DEALER_STATE", "DEALER_ZIP",
    "PROD_TYPE", "REPAIRED_YN", "MEDICAL_ATTN", "VEHICLES_TOWED_YN", "STATE_OF_INCIDENT",
    "VEHICLE_OPERATOR",
]
# RCL.txt: 29 fields, last updated May 2025. CONEQUENCE_DEFECT is NHTSA's spelling; rename it in dbt.
RCL_COLUMNS = [
    "RECORD_ID", "CAMPNO", "MAKETXT", "MODELTXT", "YEARTXT", "MFGCAMPNO", "COMPNAME", "MFGNAME",
    "BGMAN", "ENDMAN", "RCLTYPECD", "POTAFF", "ODATE", "INFLUENCED_BY", "MFGTXT", "RCDATE", "DATEA",
    "RPNO", "FMVSS", "DESC_DEFECT", "CONEQUENCE_DEFECT", "CORRECTIVE_ACTION", "NOTES", "RCL_CMPT_ID",
    "MFR_COMP_NAME", "MFR_COMP_DESC", "MFR_COMP_PTNO", "DO_NOT_DRIVE", "PARK_OUTSIDE",
]
FIELD_LINE = re.compile(r"^\s*(\d+)\s+([A-Z_]+)\s+(CHAR|NUMBER)\b")

# Shared settings for loading tab-delimited NHTSA flat files (gzip) into all-STRING tables.
FLAT_FILE_LOAD_KWARGS = dict(
    bucket=BUCKET_NAME,
    autodetect=False,
    source_format="CSV",
    field_delimiter="\t",
    quote_character="",  # tens of thousands of rows contain '"' — quoting must be off
    skip_leading_rows=0,  # the flat files have no header row
    allow_quoted_newlines=False,
    allow_jagged_rows=False,
    encoding="UTF-8",
    max_bad_records=0,
    write_disposition="WRITE_TRUNCATE",
    create_disposition="CREATE_IF_NEEDED",
    location=BQ_LOCATION,
    gcp_conn_id=GCP_CONN_ID,
)


def _bucket():
    return GCSHook(gcp_conn_id=GCP_CONN_ID).get_conn().bucket(BUCKET_NAME)


def _string_schema(columns: list[str]) -> list[dict]:
    return [{"name": c, "type": "STRING", "mode": "NULLABLE"} for c in columns]


@task
def validate_dictionary(dict_url: str, expected_columns: list[str], object_name: str) -> str:
    """Check a data dictionary still describes exactly expected_columns, and archive it with the snapshot."""
    response = requests.get(dict_url, timeout=60)
    response.raise_for_status()
    text = response.content.decode("utf-8", errors="replace")

    fields_section = text.split("FIELDS:", 1)[-1]
    parsed = [m.groups()[:2] for m in map(FIELD_LINE.match, fields_section.splitlines()) if m]
    numbers = [int(n) for n, _ in parsed]
    names = [name for _, name in parsed]

    if numbers != list(range(1, len(numbers) + 1)):
        raise ValueError(f"{dict_url}: field numbers are not contiguous from 1: {numbers}")
    if names != expected_columns:
        added = [n for n in names if n not in expected_columns]
        removed = [n for n in expected_columns if n not in names]
        raise ValueError(
            f"{dict_url} no longer matches the expected columns ({len(names)} vs {len(expected_columns)} fields). "
            f"Added: {added}. Removed: {removed}. Order changed: {not added and not removed}. "
            "Update the column list in this DAG (and downstream models) before loading."
        )
    log.info("%s matches the expected %d fields.", dict_url, len(names))

    _bucket().blob(object_name).upload_from_string(response.content, content_type="text/plain")
    log.info("Archived dictionary to gs://%s/%s", BUCKET_NAME, object_name)
    return object_name


@task
def download_to_bronze(url: str, object_name: str) -> str:
    """Stream a zip from NHTSA straight into the bronze bucket (no local copy)."""
    written = 0
    with requests.get(url, stream=True, timeout=(30, 300)) as response:
        response.raise_for_status()
        blob = _bucket().blob(object_name)
        with blob.open("wb", ignore_flush=True, content_type="application/zip") as out:
            for chunk in response.iter_content(chunk_size=CHUNK_SIZE):
                out.write(chunk)
                written += len(chunk)
    log.info("Uploaded %s (%.1f MB) to gs://%s/%s", url, written / 1e6, BUCKET_NAME, object_name)
    return object_name


@task
def repack_gzip(zip_object: str, gz_object: str, n_fields: int) -> dict:
    """Re-pack the zip's single .txt member as gzip (BigQuery loads gzip, not zip).

    Drops blank lines and fails if any other line doesn't have exactly n_fields tab-separated fields.
    Returns the number of data rows written, for check_row_count.
    """
    bucket = _bucket()
    expected_tabs = n_fields - 1
    rows = blank = 0
    buffer = bytearray()

    with bucket.blob(zip_object).open("rb") as zip_stream, zipfile.ZipFile(zip_stream) as zf:
        members = [i for i in zf.infolist() if not i.is_dir()]
        if len(members) != 1 or not members[0].filename.lower().endswith(".txt"):
            raise ValueError(f"Expected exactly one .txt file in {zip_object}, found {[m.filename for m in members]}")
        member = members[0]

        with zf.open(member) as src, \
                bucket.blob(gz_object).open("wb", ignore_flush=True, content_type="application/gzip") as out, \
                gzip.GzipFile(fileobj=out, mode="wb", compresslevel=6) as gz:
            for line_no, line in enumerate(src, start=1):
                if not line.strip(b"\r\n"):
                    blank += 1
                    continue
                tabs = line.count(b"\t")
                if tabs != expected_tabs:
                    raise ValueError(
                        f"{member.filename} line {line_no}: {tabs + 1} fields, expected {n_fields}. "
                        f"Starts with: {line[:80]!r}"
                    )
                buffer += line
                rows += 1
                if len(buffer) >= CHUNK_SIZE:
                    gz.write(buffer)
                    buffer.clear()
            gz.write(buffer)

    gz_size = bucket.get_blob(gz_object).size
    log.info(
        "Re-packed %s (%.1f MB unzipped) -> gs://%s/%s (%.1f MB gzip): %d rows, %d blank lines dropped",
        member.filename, member.file_size / 1e6, BUCKET_NAME, gz_object, gz_size / 1e6, rows, blank,
    )
    return {"gz_object": gz_object, "rows": rows, "blank_lines_dropped": blank}


@task
def check_row_count(table: str, repack_results: list[dict]) -> int:
    """Fail if the loaded table's row count differs from the rows written by the re-pack task(s)."""
    expected = sum(r["rows"] for r in repack_results)
    client = BigQueryHook(gcp_conn_id=GCP_CONN_ID, location=BQ_LOCATION, use_legacy_sql=False).get_client()
    actual = client.get_table(table).num_rows
    if actual != expected:
        raise ValueError(f"{table} has {actual} rows, but the re-pack wrote {expected} ({repack_results})")
    log.info("%s row count matches the re-pack: %d rows.", table, actual)
    return actual


@dag(
    dag_id="nhtsa_flat_ingestion",
    schedule="@weekly",
    start_date=datetime(2026, 12, 1),
    catchup=False,
    default_args={"retries": 2, "retry_delay": timedelta(minutes=5)},
    tags=["nhtsa", "flat_file", "bronze"],
)
def nhtsa_flat_ingestion():

    with TaskGroup("complaints"):
        table = f"{PROJECT_ID}.nhtsa_silver.raw_complaints"
        dictionary = validate_dictionary(f"{CMPL_BASE_URL}/CMPL.txt", CMPL_COLUMNS, f"{CMPL_PREFIX}/CMPL.txt")
        zip_object = download_to_bronze(f"{CMPL_BASE_URL}/FLAT_CMPL.zip", f"{CMPL_PREFIX}/FLAT_CMPL.zip")
        repacked = repack_gzip(zip_object, f"{CMPL_PREFIX}/FLAT_CMPL.txt.gz", len(CMPL_COLUMNS))
        load = GCSToBigQueryOperator(
            task_id="load_raw_complaints",
            source_objects=[f"{CMPL_PREFIX}/FLAT_CMPL.txt.gz"],
            destination_project_dataset_table=table,
            schema_fields=_string_schema(CMPL_COLUMNS),
            **FLAT_FILE_LOAD_KWARGS,
        )
        dictionary >> zip_object
        complaints_checked = check_row_count(table, [repacked])
        repacked >> load >> complaints_checked

    with TaskGroup("recalls"):
        table = f"{PROJECT_ID}.nhtsa_silver.raw_recalls_flat"
        dictionary = validate_dictionary(f"{RCL_BASE_URL}/RCL.txt", RCL_COLUMNS, f"{RCL_PREFIX}/RCL.txt")
        load = GCSToBigQueryOperator(
            task_id="load_raw_recalls_flat",
            # One load job over both files, so WRITE_TRUNCATE replaces the table in a single step.
            source_objects=[f"{RCL_PREFIX}/{name}.txt.gz" for name in RCL_FILES.values()],
            destination_project_dataset_table=table,
            schema_fields=_string_schema(RCL_COLUMNS),
            **FLAT_FILE_LOAD_KWARGS,
        )
        repacks = []
        for key, name in RCL_FILES.items():
            zip_object = download_to_bronze.override(task_id=f"download_{key}")(
                f"{RCL_BASE_URL}/{name}.zip", f"{RCL_PREFIX}/{name}.zip"
            )
            repacked = repack_gzip.override(task_id=f"repack_{key}")(
                zip_object, f"{RCL_PREFIX}/{name}.txt.gz", len(RCL_COLUMNS)
            )
            dictionary >> zip_object
            repacked >> load
            repacks.append(repacked)
        recalls_checked = check_row_count(table, repacks)
        load >> recalls_checked

    # Seeds, staging models and their tests for the flat files (everything tagged flat_weekly).
    dbt_build_flat = BashOperator(
        task_id="dbt_build_flat",
        bash_command=f"cd {DBT_PROJECT_DIR} && dbt build --select tag:flat_weekly",
    )
    [complaints_checked, recalls_checked] >> dbt_build_flat


nhtsa_flat_ingestion()
