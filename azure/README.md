# Azure deployment path

The local Docker path remains the quickest way to explore the pipeline. This folder adds an Azure path using ADLS Gen2, Azure Databricks, Unity Catalog, and Azure Data Factory. The project does not provision resources automatically; deploy the Bicep template only in an Azure subscription where you are authorized to create these resources.

## Architecture

```mermaid
flowchart LR
    G[Python synthetic batch] --> U[ADLS Gen2 landing]
    A[Azure Data Factory pipeline] --> J[Databricks serverless job]
    J --> D[Azure Databricks notebook]
    U --> D
    D --> B[ADLS bronze / silver / gold Parquet]
    D --> Q[Quarantine + run metrics]
    UC[Unity Catalog + Access Connector managed identity] -. authorizes .-> U
    UC -. authorizes .-> B
```

The pipeline reads and writes `abfss://` paths directly. On Databricks, use Unity Catalog storage credentials and external locations backed by an Azure Databricks Access Connector managed identity. The Unity Catalog identity is granted storage access with Azure RBAC; the notebook contains no storage keys or client secrets. Microsoft documents the `abfss://<filesystem>@<account>.dfs.core.windows.net/<path>` format and the Access Connector / `Storage Blob Data Contributor` setup in its [Unity Catalog ADLS guide](https://learn.microsoft.com/en-us/azure/databricks/getting-started/starter-journey/access-your-data/cloud-object-storage/azure).

## 1. Provision the lake and identity

Use an existing resource group and a globally unique lowercase storage account name:

```powershell
az deployment group create `
  --resource-group <resource-group> `
  --template-file azure/bicep/main.bicep `
  --parameters storageAccountName=<unique-storage-account>
```

The template creates an HNS-enabled storage account, private `landing` and `lakehouse` filesystems, a Databricks Access Connector with a system-assigned managed identity, and a `Storage Blob Data Contributor` role assignment. Its role assignment is scoped to the storage account for this demo. For a production environment, restrict storage permissions to the required filesystems and align the role setup with your Unity Catalog governance model.

The deployment outputs provide the two roots to use below:

- `landingRoot`: `abfss://landing@<account>.dfs.core.windows.net/retailpulse/raw`
- `lakehouseRoot`: `abfss://lakehouse@<account>.dfs.core.windows.net/retailpulse`

In the Databricks workspace, create a Unity Catalog storage credential using the Access Connector resource ID, then create external locations for the `landing` and `lakehouse` paths. Grant the notebook's run identity the required external-location permissions.

## 2. Generate and upload a source batch

Install the optional Azure SDK dependencies and authenticate with an identity that has write access to the `landing` filesystem:

```powershell
pip install -r azure/requirements.txt
az login
$env:PYTHONPATH = "src"
python -m retailpulse.generate --business-date 2026-11-29 --raw-root data/raw
python azure/upload_batch_to_adls.py `
  --storage-account <unique-storage-account> `
  --file-system landing `
  --raw-root data/raw `
  --business-date 2026-11-29
```

The uploader uses `DefaultAzureCredential`, creates the date directory if needed, and overwrites the same date's files on retry.

## 3. Configure Databricks

1. Add this project to a Databricks Git folder. The checked-in notebook source is `azure/databricks/retailpulse_pipeline.py`.
2. Create a Databricks job with a notebook task using serverless compute. Select the notebook in the Git folder and configure these **task parameters**:

```text
raw_root  = abfss://landing@<account>.dfs.core.windows.net/retailpulse/raw
lake_root = abfss://lakehouse@<account>.dfs.core.windows.net/retailpulse
repo_root = /Workspace/Users/<your-email>/retailpulse-data-platform
```

3. Run the Databricks job manually and check its quality gate and row counts.
4. Add the Data Factory managed identity to the Databricks workspace as an Entra-managed service principal. Grant it `Can Manage Run` on the job. The job's own Run as identity needs access to the notebook, Git folder, and external locations.
5. In Data Factory, create an Azure Databricks linked service named `LS_AzureDatabricks_RetailPulse` using managed identity and the Serverless option. Test its connection.
6. Create a pipeline with a Databricks **Job** activity, select the linked service and the existing Databricks job. The job task already supplies the three notebook parameters; remove empty activity parameter rows. Alternatively, adapt `azure/adf/pipeline.json` and provide its `databricks_job_id` pipeline parameter.
7. Validate and publish the pipeline, then run it once and confirm the activity succeeds. Add a schedule only when needed; this project currently uploads synthetic source batches manually, so scheduling the transformation alone does not generate new input.

Data Factory starts the existing Databricks job and monitors its result. See [ADF Databricks Job activity](https://learn.microsoft.com/en-us/azure/data-factory/transform-data-databricks-job).

To explore the resulting datasets, open `azure/databricks/retailpulse_analysis.py` in the Databricks Git folder, run its first cell, and set the `lake_root` widget to the ADLS lakehouse root. Run the remaining cells to display daily sales, revenue by category, and the ten products with the highest completed-sales revenue.

## Resume wording after you deploy and run it

**RetailPulse — Azure Retail Lakehouse** | Personal Project  
**Tech:** Azure Data Lake Storage Gen2, Azure Databricks, PySpark, Spark SQL, Azure Data Factory, Unity Catalog, Python, Bicep

Built a batch lakehouse with ADLS Gen2 landing and curated layers, PySpark transformations on Azure Databricks, and Azure Data Factory orchestration. Added Unity Catalog governed storage access with a managed identity, replay-safe daily batches, data-quality gates, quarantine outputs, and run metrics.

Only include Azure deployment and measured throughput/row counts on your resume after you have deployed and run this path in your own subscription.
