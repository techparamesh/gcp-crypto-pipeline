"""
Airflow DAG: loads whatever CSV is currently sitting in the GCS bucket into
BigQuery (full overwrite), on a daily schedule.

This is a decoupled alternative to dag_crypto_pipeline.py's all-in-one task —
useful if you want ingestion (API -> GCS) and loading (GCS -> BigQuery) to run
on independent schedules. Don't enable this alongside dag_crypto_pipeline.py;
both write to the same table and would conflict.
"""

import io
from datetime import timedelta

import pandas as pd
from airflow import DAG
from airflow.models import Variable
from airflow.operators.python_operator import PythonOperator
from airflow.utils.dates import days_ago
from google.cloud import bigquery, storage


def load_csv_to_bigquery(bucket_name, file_name, project_id, dataset_id, table_id):
    bigquery_client = bigquery.Client(project=project_id)
    table_ref = bigquery_client.dataset(dataset_id).table(table_id)

    storage_client = storage.Client(project=project_id)
    bucket = storage_client.bucket(bucket_name)
    blob = bucket.blob(file_name)

    content = blob.download_as_text()
    df = pd.read_csv(io.StringIO(content))

    job_config = bigquery.LoadJobConfig(write_disposition=bigquery.WriteDisposition.WRITE_TRUNCATE)
    load_job = bigquery_client.load_table_from_dataframe(df, table_ref, job_config=job_config)
    load_job.result()

    print(f"Table {table_id} in dataset {dataset_id} updated successfully.")


bucket_name = Variable.get("bucket_name", default_var="cryptodteng2")
file_name = Variable.get("file_name", default_var="cryptodata.csv")
dataset_id = Variable.get("dataset_id", default_var="rawdata")
table_id = Variable.get("table_id", default_var="cryptodata")
project_id = Variable.get("project_id", default_var="datamanagement-421901")

default_args = {
    "owner": "airflow",
    "depends_on_past": False,
    "start_date": days_ago(1),
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
}

dag = DAG(
    "load_csv_to_bigquery",
    default_args=default_args,
    description="Load CSV data from GCS to BigQuery",
    schedule_interval=timedelta(days=1),
)

with dag:
    load_task = PythonOperator(
        task_id="load_csv_to_bq",
        python_callable=load_csv_to_bigquery,
        op_kwargs={
            "bucket_name": bucket_name,
            "file_name": file_name,
            "dataset_id": dataset_id,
            "table_id": table_id,
            "project_id": project_id,
        },
    )
