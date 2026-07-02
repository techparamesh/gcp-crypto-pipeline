"""
Airflow DAG: fetches live crypto asset data from the CoinCap API every 15 minutes,
merges it into a running CSV in Google Cloud Storage, and loads the merged dataset
into BigQuery (full overwrite each run).

Everything (API fetch → GCS merge → BigQuery load) happens in one task so a single
run always leaves both the bucket and the table in sync. See dag_load_gcs_to_bq.py
for a decoupled variant that only handles the GCS -> BigQuery half — don't enable
both DAGs at once, since they'd race to load the same table.
"""

import io
from datetime import timedelta

import google.api_core.exceptions
import pandas as pd
import requests
from airflow import DAG
from airflow.models import Variable
from airflow.operators.python_operator import PythonOperator
from airflow.utils.dates import days_ago
from google.cloud import bigquery, storage

COINCAP_API_URL = "https://api.coincap.io/v2/assets"


def scrape_and_merge(bucket_name, file_name, project_id, dataset_id, table_id):
    # API key is read from an Airflow Variable, never hardcoded.
    api_key = Variable.get("coincap_api_key")
    headers = {"Authorization": api_key}
    response = requests.get(COINCAP_API_URL, headers=headers)
    response.raise_for_status()
    new_data = pd.DataFrame(response.json()["data"])

    # Google Cloud Storage — merge with whatever's already been collected
    client = storage.Client()
    bucket = client.get_bucket(bucket_name)
    blob = bucket.blob(file_name)

    if blob.exists():
        content = blob.download_as_text()
        existing_data = pd.read_csv(io.StringIO(content))
        merged_data = pd.concat([existing_data, new_data], ignore_index=True)
    else:
        merged_data = new_data

    for column in merged_data.columns:
        try:
            merged_data[column] = pd.to_numeric(merged_data[column])
        except ValueError:
            pass

    blob.upload_from_string(merged_data.to_csv(index=False), content_type="text/csv")

    # Google BigQuery — load (overwrite) the merged dataset
    bq_client = bigquery.Client(project=project_id)
    dataset_ref = bigquery.DatasetReference(project_id, dataset_id)
    try:
        bq_client.get_dataset(dataset_ref)
    except google.api_core.exceptions.NotFound:
        bq_client.create_dataset(bigquery.Dataset(dataset_ref))

    table_ref = dataset_ref.table(table_id)
    job_config = bigquery.LoadJobConfig(
        autodetect=True,
        write_disposition=bigquery.WriteDisposition.WRITE_TRUNCATE,
        source_format=bigquery.SourceFormat.CSV,
        skip_leading_rows=1,
    )

    load_job = bq_client.load_table_from_dataframe(merged_data, table_ref, job_config=job_config)
    load_job.result()
    table = bq_client.get_table(table_ref)
    print(f"Loaded {table.num_rows} rows to {project_id}.{dataset_id}.{table_id}.")

    return merged_data


bucket_name = Variable.get("bucket_name", default_var="cryptodteng2")
file_name = Variable.get("file_name", default_var="cryptodata.csv")
project_id = Variable.get("project_id", default_var="datamanagement-421901")
dataset_id = Variable.get("dataset_id", default_var="rawdata")
table_id = Variable.get("table_id", default_var="cryptodata")

default_args = {
    "owner": "airflow",
    "depends_on_past": False,
    "start_date": days_ago(1),
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
}

dag = DAG(
    "crypto_data_pipeline",
    default_args=default_args,
    description="Fetch and merge crypto data into GCS, then load into BigQuery",
    schedule_interval=timedelta(minutes=15),
)

with dag:
    t1 = PythonOperator(
        task_id="scrape_and_merge_task",
        python_callable=scrape_and_merge,
        op_kwargs={
            "bucket_name": bucket_name,
            "file_name": file_name,
            "project_id": project_id,
            "dataset_id": dataset_id,
            "table_id": table_id,
        },
    )
