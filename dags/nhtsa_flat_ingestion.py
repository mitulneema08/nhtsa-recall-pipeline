"""Weekly ingestion of NHTSA's consumer-complaints flat file (FLAT_CMPL) into BigQuery.

Bronze: gs://<bucket>/nhtsa_flat/complaints/<data_interval_end>/{CMPL.txt, FLAT_CMPL.zip, FLAT_CMPL.txt.gz}
Silver: nhtsa_silver.raw_complaints (all STRING, WRITE_TRUNCATE)

Bronze objects under nhtsa_flat/ expire after 30 days (Terraform lifecycle rule).
"""
from __future__ import annotations

import gzip
import logging
import re
import shutil
import zipfile
from datetime import datetime, timedelta

import requests
from airflow.decorators import dag, task
from airflow.providers.google.cloud.hooks.gcs import GCSHook
from airflow.providers.google.cloud.transfers.gcs_to_bigquery import GCSToBigQueryOperator

log = logging.getLogger(__name__)

BASE_URL = "https://static.nhtsa.gov/odi/ffdd/cmpl"
BUCKET_NAME = "nhtsa-recall-pipeline-bronze"
PROJECT_ID = "nhtsa-recall-pipeline"
GCP_CONN_ID = "google_cloud_default"
# Snapshot folder keyed on the run's data-interval end (the date the weekly run covers up to).
PREFIX = "nhtsa_flat/complaints/{{ data_interval_end | ds }}"
CHUNK_SIZE = 8 * 1024 * 1024

# Field names from CMPL.txt (51 fields, last updated April 30, 2026). validate_dictionary fails the
# run if NHTSA changes the dictionary, so the raw table's shape never changes silently.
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
FIELD_LINE = re.compile(r"^\s*(\d+)\s+([A-Z_]+)\s+(CHAR|NUMBER)\b")


def _bucket():
    return GCSHook(gcp_conn_id=GCP_CONN_ID).get_conn().bucket(BUCKET_NAME)


@dag(
    dag_id="nhtsa_flat_ingestion",
    schedule="@weekly",
    start_date=datetime(2026, 12, 1),
    catchup=False,
    default_args={"retries": 2, "retry_delay": timedelta(minutes=5)},
    tags=["nhtsa", "flat_file", "bronze"],
)
def nhtsa_flat_ingestion():

    @task
    def validate_dictionary(prefix: str) -> str:
        """Check CMPL.txt still describes exactly CMPL_COLUMNS, and archive it with the snapshot."""
        response = requests.get(f"{BASE_URL}/CMPL.txt", timeout=60)
        response.raise_for_status()
        text = response.content.decode("utf-8", errors="replace")

        fields_section = text.split("FIELDS:", 1)[-1]
        parsed = [m.groups()[:2] for m in map(FIELD_LINE.match, fields_section.splitlines()) if m]
        numbers = [int(n) for n, _ in parsed]
        names = [name for _, name in parsed]

        if numbers != list(range(1, len(numbers) + 1)):
            raise ValueError(f"CMPL.txt field numbers are not contiguous from 1: {numbers}")
        if names != CMPL_COLUMNS:
            added = [n for n in names if n not in CMPL_COLUMNS]
            removed = [n for n in CMPL_COLUMNS if n not in names]
            raise ValueError(
                f"CMPL.txt no longer matches CMPL_COLUMNS ({len(names)} vs {len(CMPL_COLUMNS)} fields). "
                f"Added: {added}. Removed: {removed}. Order changed: {not added and not removed}. "
                "Update CMPL_COLUMNS (and downstream models) before loading."
            )
        log.info("CMPL.txt matches the expected %d fields.", len(names))

        object_name = f"{prefix}/CMPL.txt"
        _bucket().blob(object_name).upload_from_string(response.content, content_type="text/plain")
        log.info("Archived dictionary to gs://%s/%s", BUCKET_NAME, object_name)
        return object_name

    @task
    def download_to_bronze(prefix: str) -> str:
        """Stream FLAT_CMPL.zip from NHTSA straight into the bronze bucket (no local copy)."""
        object_name = f"{prefix}/FLAT_CMPL.zip"
        url = f"{BASE_URL}/FLAT_CMPL.zip"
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
    def unzip_in_gcs(zip_object: str, prefix: str) -> str:
        """Re-pack the single .txt member of the zip as gzip (BigQuery can load gzip, not zip)."""
        bucket = _bucket()
        gz_object = f"{prefix}/FLAT_CMPL.txt.gz"
        with bucket.blob(zip_object).open("rb") as zip_stream, zipfile.ZipFile(zip_stream) as zf:
            members = [i for i in zf.infolist() if not i.is_dir()]
            if len(members) != 1 or not members[0].filename.lower().endswith(".txt"):
                raise ValueError(f"Expected exactly one .txt file in {zip_object}, found {[m.filename for m in members]}")
            member = members[0]

            with zf.open(member) as src:
                first_line = src.readline()
            n_fields = len(first_line.decode("utf-8", errors="replace").rstrip("\r\n").split("\t"))
            if n_fields != len(CMPL_COLUMNS):
                raise ValueError(f"First row of {member.filename} has {n_fields} fields, expected {len(CMPL_COLUMNS)}")

            with zf.open(member) as src, \
                    bucket.blob(gz_object).open("wb", ignore_flush=True, content_type="application/gzip") as out, \
                    gzip.GzipFile(fileobj=out, mode="wb", compresslevel=6) as gz:
                shutil.copyfileobj(src, gz, length=CHUNK_SIZE)

        gz_size = bucket.get_blob(gz_object).size
        log.info(
            "Re-packed %s: zip member %.1f MB unzipped (%.1f MB compressed) -> gs://%s/%s (%.1f MB gzip)",
            member.filename, member.file_size / 1e6, member.compress_size / 1e6, BUCKET_NAME, gz_object, gz_size / 1e6,
        )
        return gz_object

    load_raw_complaints = GCSToBigQueryOperator(
        task_id="load_raw_complaints",
        bucket=BUCKET_NAME,
        source_objects=[f"{PREFIX}/FLAT_CMPL.txt.gz"],
        destination_project_dataset_table=f"{PROJECT_ID}.nhtsa_silver.raw_complaints",
        schema_fields=[{"name": c, "type": "STRING", "mode": "NULLABLE"} for c in CMPL_COLUMNS],
        autodetect=False,
        source_format="CSV",
        field_delimiter="\t",
        quote_character="",  # ~174k complaints contain '"' — quoting must be off
        skip_leading_rows=0,  # FLAT_CMPL.txt has no header row
        allow_quoted_newlines=False,
        allow_jagged_rows=False,
        encoding="UTF-8",
        max_bad_records=0,
        write_disposition="WRITE_TRUNCATE",
        create_disposition="CREATE_IF_NEEDED",
        location="us-central1",
        gcp_conn_id=GCP_CONN_ID,
    )

    zip_object = download_to_bronze(PREFIX)
    validate_dictionary(PREFIX) >> zip_object
    unzip_in_gcs(zip_object, PREFIX) >> load_raw_complaints


nhtsa_flat_ingestion()
