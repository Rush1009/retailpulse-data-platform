[![RetailPulse CI](https://github.com/Rush1009/retailpulse-data-platform/actions/workflows/ci.yml/badge.svg)](https://github.com/Rush1009/retailpulse-data-platform/actions/workflows/ci.yml)

![Python](https://img.shields.io/badge/Python-3.11-3776AB?logo=python&logoColor=white)
![PySpark](https://img.shields.io/badge/PySpark- Spark-E25A1C?logo=apachespark&logoColor=white)
![Azure](https://img.shields.io/badge/Azure-Data%20Platform-0078D4?logo=microsoftazure&logoColor=white)
![Infrastructure](https://img.shields.io/badge/Infrastructure-Bicep-0078D4)

# RetailPulse — Retail data lakehouse

RetailPulse is a portfolio project for a small retail analytics platform. It generates repeatable synthetic source batches, lands them as JSON Lines, processes them with PySpark into Parquet lake layers, and publishes analytics marts. The repository includes a local Airflow/Docker path and an Azure deployment path using ADLS Gen2, Azure Databricks, Unity Catalog, and Azure Data Factory.

The first version is deliberately runnable on a laptop. It demonstrates batch ingestion, schema handling, deduplication, referential integrity, dimensional analytics, idempotent full refreshes, and orchestration without requiring cloud credentials or paid services.

## Architecture

```mermaid
flowchart LR
    G[Deterministic source generator] --> R[Raw JSONL batches]
    R --> B[Bronze Parquet]
    B --> S[Silver: cleaned entities]
    S --> F[Gold: order item fact]
    F --> M[Daily sales / product / customer marts]
    S --> Q[Quarantine + quality metrics]
    A[Airflow daily DAG] --> G
    A --> B
```

### Stack

- Python for source generation and pipeline operations
- PySpark for typed ingestion, deduplication, quality checks, and transformations
- Parquet for bronze, silver, and gold storage
- Spark SQL for analytics mart definitions
- Apache Airflow for local scheduling, retries, and task visibility
- ADLS Gen2, Azure Databricks, Unity Catalog, and Azure Data Factory for the cloud path
- Bicep for Azure storage and managed identity resources
- Docker Compose for a repeatable local environment

## Run locally with Docker

Requirements: Docker Desktop with Compose enabled.

```powershell
docker compose up --build
```

Airflow is available at [http://localhost:8080](http://localhost:8080). The standalone Airflow command prints the local admin password in the container logs:

```powershell
docker compose logs airflow
```

Open the `retailpulse_daily` DAG and trigger it. The DAG generates a deterministic batch for its logical date and rebuilds the lake from all landed batches. Rerunning the same date replaces that date's source batch, so retries do not duplicate its generated records. The Spark outputs are full-refresh outputs, so rerunning the pipeline produces the same results for the same raw inputs.

Generated inputs are written under `data/raw/`. Parquet layers, quarantine files, and the run metrics document are written under `data/lake/`.

To stop the local services:

```powershell
docker compose down
```

## Run the pipeline directly

Requires Python 3.11 and Java 17 or newer.

```powershell
python -m venv .venv
.venv\Scripts\Activate.ps1
pip install -r requirements.txt
$env:PYTHONPATH = "src"
python -m retailpulse.generate --business-date 2026-11-29 --raw-root data/raw
python -m retailpulse.pipeline --raw-root data/raw --lake-root data/lake
```

The generator is seeded by business date. It creates customers, products, and order-item events, including a small number of duplicate and malformed records so that the cleaning and quarantine paths are visible in a demo.

## Azure deployment

The PySpark pipeline also reads and writes ADLS Gen2 paths using `abfss://`. The Azure assets include Bicep for the storage account and Databricks Access Connector, a source-batch uploader that uses Azure identity, a Databricks notebook entry point, and an Azure Data Factory pipeline definition. See [the Azure deployment guide](azure/README.md) for setup and identity steps. Cloud resources are not provisioned by the local Docker workflow.

A serverless Databricks run on the synthetic sample completed in approximately 1 minute 18 seconds, producing 1,971 order-item facts and 204 daily sales rows. Its quality gate passed with an order-item rejection rate of 0.1519%. The gold daily-sales dataset was read back from ADLS in a notebook. A manually triggered Data Factory pipeline then successfully ran the Databricks job in approximately 1 minute 44 seconds.

## Data products

| Layer | Contents |
| --- | --- |
| `bronze/` | Typed source records with source-file lineage |
| `silver/` | Latest customer/product records and validated order items |
| `gold/fact_order_items/` | Enriched line-level fact with customer/product attributes and revenue |
| `gold/daily_sales/` | Completed sales by day, product category, and customer city |
| `gold/product_performance/` | Units, revenue, and orders by product |
| `gold/customer_360/` | Lifetime completed-order metrics by customer |
| `quality/quarantine/` | Invalid records grouped by source entity |
| `quality/run_metrics.json` (local) / `quality/run_metrics/` (ADLS) | Source, accepted, rejected, and output row counts for the latest run |

## Project decisions and next increments

- **Replayability:** source batches are keyed by business date, and the Spark job rebuilds output directories from the complete raw history. This keeps local retries and backfills straightforward.
- **Data quality:** records with invalid required fields, bad statuses, nonpositive quantities, or missing dimension references are quarantined. The job fails if the rejection rate exceeds the configured threshold.
- **Lineage:** silver records retain the source filename for traceability.
- **Cloud identity:** the Azure Databricks path is designed around a Unity Catalog storage credential backed by an Access Connector managed identity. The local Azure uploader uses `DefaultAzureCredential` rather than embedding a key.
- **Next increment:** add Kafka or Azure Event Hubs ingestion for clickstream events if the target role emphasizes streaming.

## Naukri resume entry

**RetailPulse — Azure Retail Lakehouse** | Personal Project  
**Tech:** Azure Data Factory, Azure Data Lake Storage Gen2, Azure Databricks, PySpark, Spark SQL, Unity Catalog, Python, Bicep

Built a retail batch lakehouse with ADLS Gen2 landing and curated layers and PySpark transformations on Azure Databricks. Orchestrated a serverless Databricks job using Azure Data Factory and added governed storage access using a managed identity, repeatable synthetic batches, data-quality gates, quarantine outputs, and run metrics. A serverless run produced 1,971 order-item facts and 204 daily sales rows.

The source data is synthetic and the source-batch upload is manual. The Data Factory pipeline was manually triggered; a schedule has not been verified. For interview talking points, see [resume notes](RESUME_NOTES.md).

## Repository layout

```text
outputs/retailpulse-data-platform/
├── azure/                # ADLS uploader, Databricks notebook, ADF JSON, Bicep
├── dags/                 # Airflow DAG
├── data/                 # Local input and output mount
├── sql/gold/              # Spark SQL mart definitions
├── src/retailpulse/       # Generator, configuration, and Spark pipeline
├── Dockerfile
├── docker-compose.yml
└── requirements.txt
```
