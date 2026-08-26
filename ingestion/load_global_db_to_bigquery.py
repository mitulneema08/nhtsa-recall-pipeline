"""
Load the synthetic Global database (already uploaded to GCS Bronze) into raw
BigQuery tables in nhtsa_silver -- same NDJSON-autodetect pattern the real
GCSToBigQueryOperator uses in the Airflow DAG, just run manually since this is
a one-time historical batch, not a scheduled task.

Run after generate_global_db.py and the two `gcloud storage cp` uploads:
    uv run python load_global_db_to_bigquery.py
"""

from google.cloud import bigquery

PROJECT_ID = "nhtsa-recall-pipeline"
BRONZE_BUCKET = "nhtsa-recall-pipeline-bronze"
DATASET = "nhtsa_silver"

TABLES = {
    "raw_global_recall_campaign": f"gs://{BRONZE_BUCKET}/global_db/recall_campaign.json",
    "raw_global_recall_completion": f"gs://{BRONZE_BUCKET}/global_db/recall_completion_tracking.json",
}


def main():
    client = bigquery.Client(project=PROJECT_ID)

    for table_name, source_uri in TABLES.items():
        destination = f"{PROJECT_ID}.{DATASET}.{table_name}"
        job_config = bigquery.LoadJobConfig(
            source_format=bigquery.SourceFormat.NEWLINE_DELIMITED_JSON,
            autodetect=True,
            write_disposition=bigquery.WriteDisposition.WRITE_TRUNCATE,
        )

        print(f"Loading {source_uri} -> {destination} ...")
        load_job = client.load_table_from_uri(source_uri, destination, job_config=job_config)
        load_job.result()  # blocks until the job finishes, raises on failure

        table = client.get_table(destination)
        print(f"  Done. {table.num_rows} rows landed in {destination}.")


if __name__ == "__main__":
    main()