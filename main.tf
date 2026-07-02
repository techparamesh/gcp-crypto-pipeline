terraform {
  required_version = ">= 1.0"

  # A local backend is fine for solo/demo use, but state should live in a remote
  # backend (e.g. a GCS bucket) for anything beyond a single-machine experiment —
  # local state can't be shared, versioned, or locked against concurrent runs.
  backend "local" {}

  required_providers {
    google = {
      source = "hashicorp/google"
    }
  }
}

# Google Cloud Provider
provider "google" {
  project = var.project_id
  region  = "europe-west3"
  zone    = "europe-west3-a"
}

resource "google_project_service" "services" {
  for_each = toset([
    "bigquery.googleapis.com",
    "storage.googleapis.com",
  ])

  project = var.project_id
  service = each.key
}

# BigQuery Dataset for raw data
resource "google_bigquery_dataset" "rawdata_dataset" {
  dataset_id = "rawdata"
  project_id = var.project_id
  location   = "europe-west3"
}

# BigQuery Table in rawdata dataset
resource "google_bigquery_table" "cryptodata_table" {
  table_id   = "cryptodata"
  dataset_id = google_bigquery_dataset.rawdata_dataset.dataset_id
  project_id = var.project_id
}

# BigQuery Dataset for target/transformed data
resource "google_bigquery_dataset" "targetdata_dataset" {
  dataset_id = "targetdata"
  project_id = var.project_id
  location   = "europe-west3"
}

# Storage Bucket — landing zone for the raw CSV the Airflow DAG writes to
resource "google_storage_bucket" "cryptodatamag2_bucket" {
  name     = "cryptodatamag2"
  location = "europe-west3"
}

# Outputs
output "rawdata_dataset_id" {
  value = google_bigquery_dataset.rawdata_dataset.dataset_id
}

output "targetdata_dataset_id" {
  value = google_bigquery_dataset.targetdata_dataset.dataset_id
}

output "cryptodatamag2_bucket_name" {
  value = google_storage_bucket.cryptodatamag2_bucket.name
}
