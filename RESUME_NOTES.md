# RetailPulse — portfolio and interview notes

## Resume entry

**RetailPulse | Azure Data Engineering Personal Project**

**Technologies:** Azure Data Factory, Azure Data Lake Storage Gen2, Azure Databricks, PySpark, Spark SQL, Unity Catalog, Python, Bicep, GitHub

- Built a retail batch lakehouse that reads synthetic customer, product, and order data from ADLS Gen2 and produces bronze, silver, gold, and quarantine datasets in Parquet.
- Implemented PySpark transformations for schema validation, deduplication, referential checks, and sales analytics, with Unity Catalog external locations backed by a managed identity.
- Orchestrated a serverless Databricks job using a Data Factory pipeline and managed identity; a manually triggered pipeline run succeeded in 1 minute 44 seconds.
- Ran the serverless Databricks job on a synthetic batch, producing 1,971 order-item fact rows and 204 daily sales rows; the quality gate passed with a 0.1519% order-item rejection rate. One observed run completed in approximately 1 minute 18 seconds.

The sample was generated for this project; do not represent these figures as production throughput or client data.

## How to explain the project

1. **Source:** A deterministic Python generator creates a dated synthetic batch of customers, products, and order items. A local uploader places its JSONL files in the ADLS landing container.
2. **Bronze:** A Databricks notebook launches the PySpark pipeline, which reads typed JSONL records and writes bronze Parquet with source-file lineage.
3. **Silver:** The pipeline standardizes fields, removes duplicates, checks required values and dimension references, and separates invalid records for quarantine.
4. **Gold:** Spark SQL produces daily sales, product performance, and customer 360 datasets alongside an enriched order-item fact dataset.
5. **Quality:** The pipeline reports row counts and rejects the run when no valid order items remain or the rejection rate exceeds the configured threshold.
6. **Security:** Unity Catalog external locations use an Azure Databricks Access Connector managed identity to access the landing and lakehouse paths.
7. **Replay:** Re-uploading a generated date overwrites that date's input files; the transformation rebuilds outputs from all landed batches. It is a full refresh, not an incremental merge.

Azure Data Factory successfully triggered the existing Databricks job in a manual run. The current source generation and upload are manual steps; an ADF schedule alone would rerun the existing input rather than generate a new daily batch.
