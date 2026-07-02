# Crypto Data Pipeline — GCS → BigQuery on Airflow

An automated pipeline that pulls live cryptocurrency market data from the CoinCap API every 15 minutes, lands it in Google Cloud Storage, and loads it into BigQuery for analysis — orchestrated with Airflow, with the underlying GCP infrastructure defined as code in Terraform.

## Why it's built this way

The core design decision here is keeping ingestion and load in one atomic task (`dag_crypto_pipeline.py`) rather than two separate steps: every DAG run either fully succeeds (bucket and table both updated and in sync) or fully fails, with no window where the CSV in GCS has newer data than what's actually in BigQuery. `dag_load_gcs_to_bq.py` is included alongside it as an alternate, decoupled design — same end result, but ingestion and loading run on independent schedules — useful if you want to change how often you scrape versus how often you refresh the analytics table. The two aren't meant to run simultaneously; running both against the same table would just have them race each other.

## Architecture

```
CoinCap API (crypto asset prices)
        │
        ▼
Airflow DAG (every 15 min)
        │
        ├──► merge into running CSV  ──►  GCS bucket
        │
        ▼
   BigQuery (WRITE_TRUNCATE load, full overwrite each run)
```

Infrastructure (the BigQuery datasets, the table, the GCS bucket, and the required GCP APIs) is provisioned via Terraform rather than clicked together in the console, so the whole environment is reproducible from `terraform apply`.

## Setup

### Infrastructure

```bash
cd terraform
cp terraform.tfvars.example terraform.tfvars   # then fill in your real project_id
terraform init
terraform plan
terraform apply
```

State is configured with a local backend by default — fine for solo use, but for anything beyond a single-machine setup, switch the `backend "local" {}` block in `main.tf` to a remote GCS backend so state can be shared and locked properly.

### Airflow

```bash
pip install -r requirements.txt
```

Set the following as Airflow Variables (Admin → Variables in the UI, or `airflow variables set`) before enabling either DAG:

| Variable | Purpose |
|---|---|
| `coincap_api_key` | CoinCap API key — **required**, no default |
| `bucket_name` | GCS bucket for the raw CSV (defaults to `cryptodteng2`) |
| `file_name` | CSV filename in the bucket (defaults to `cryptodata.csv`) |
| `project_id` | GCP project ID (defaults to the demo project used during development) |
| `dataset_id` | BigQuery dataset (defaults to `rawdata`) |
| `table_id` | BigQuery table (defaults to `cryptodata`) |

Then drop `dags/dag_crypto_pipeline.py` (and, if you want the decoupled variant instead, `dags/dag_load_gcs_to_bq.py`) into your Airflow `dags/` folder.

## Project structure

```
.
├── dags/
│   ├── dag_crypto_pipeline.py     # Fetch + merge + load, all-in-one, every 15 min
│   └── dag_load_gcs_to_bq.py       # Decoupled GCS -> BigQuery load, daily
├── terraform/
│   ├── main.tf                     # BigQuery datasets/table, GCS bucket, required APIs
│   ├── variables.tf                # project_id variable declaration
│   ├── terraform.tfvars.example
│   └── .terraform.lock.hcl
├── requirements.txt
└── .gitignore
```

## Known limitations

- No deduplication logic beyond the merge itself — if the same CoinCap snapshot were somehow fetched twice, both copies would land in the CSV and the table.
- The BigQuery load is a full overwrite (`WRITE_TRUNCATE`) each run rather than an append, so historical granularity depends entirely on whatever's accumulated in the GCS CSV, not in BigQuery's own history.
- No dbt layer or downstream transformation/dashboard currently included in this repo — this covers ingestion and infrastructure, not analytics on top of the raw table.

## License

MIT
