# Azure Retail Data Engineering Project

An end-to-end retail analytics project demonstrating incremental ingestion from a local MySQL database, cloud-based orchestration, a governed Delta Lake Medallion architecture, and reporting in Power BI. The project uses synthetic retail data to demonstrate common data engineering patterns without requiring a real customer dataset.

## Architecture

```mermaid
flowchart TD
    PY[Python daily data generator - manual] --> MYSQL[(Local MySQL retail_db)]
    SCH[ADF schedule - daily 07:30 IST] --> ADF[ADF incremental ingestion]
    MYSQL --> SHIR[Self-hosted Integration Runtime]
    SHIR --> ADF
    CTRL[(ADLS control - watermarks)] <--> ADF
    ADF --> LAND[(ADLS landing - CSV files)]
    ADF -->|After all tables succeed| JOB[Databricks Lakeflow Job]
    JOB --> PIPE[Lakeflow pipeline]
    LAND -->|Auto Loader| BR[Bronze - raw streaming tables]
    PIPE --> BR
    BR --> SI[Silver - cleansing and CDC]
    SI --> GO[Gold - facts, dimensions and aggregates]
    UC[Unity Catalog governance] -.-> BR
    UC -.-> SI
    UC -.-> GO
    META[(ADLS metastore - managed storage)] -.-> UC
    GO --> WH[Databricks SQL warehouse]
    WH -->|Import - manual refresh| PBI[Power BI retail report]
```

## Technology stack

| Component | Technology | Responsibility |
|---|---|---|
| Data source | MySQL 8.0 | Source retail tables and change timestamps |
| Synthetic data | Python, mysql-connector-python, Keyring | Generate daily inserts and updates; protect credentials |
| Orchestration | Azure Data Factory (ADF) | Scheduled incremental extraction and downstream job execution |
| Connectivity | Self-hosted Integration Runtime (SHIR) | Connect ADF to the local database |
| Storage | Azure Data Lake Storage Gen2 | Raw CSV files, watermark control files, managed table storage |
| Processing | Azure Databricks, Lakeflow, Auto Loader | Incremental file discovery, transformations, change processing |
| Storage format | Delta Lake | Lakehouse tables and transactional processing |
| Governance | Unity Catalog | Catalogs, schemas, storage locations and access control |
| Reporting | Power BI, Databricks SQL warehouse | Import-mode retail report |
| Version control | GitHub | Source code and configuration snapshots |

## Source schema and synthetic data

The `retail_db` database contains four business tables and a daily load log. The original sample dataset consisted of approximately 1,000 customers, 200 products, 20 stores and 10,000 sales. `sales` references real customer, product and store IDs through foreign keys; its `unit_price` captures the product price at the time of the synthetic sale.

| Table | Primary key | Example columns | Daily inserts | Daily updates |
|---|---|---|---:|---:|
| `customers` | `customer_id` | `customer_name`, `city`, `state` | 10 | 5 |
| `products` | `product_id` | `product_name`, `category`, `price` | 2 | 5 |
| `stores` | `store_id` | `store_name`, `city`, `state` | 0 | 1 |
| `sales` | `sale_id` | `customer_id`, `product_id`, `store_id`, `quantity`, `unit_price`, `sale_date` | 200 | 0 |
| `daily_load_log` | `load_date` | `completed_at` | 1 per successful load | 0 |

The business tables have `created_at` and `updated_at` timestamps. MySQL automatically maintains `updated_at` when rows change. The daily generator uses a unique date in `daily_load_log` and runs its inserts, updates and log write in a single InnoDB transaction, preventing a second successful batch on the same date. Its default business date is India Standard Time (IST).

## ADLS Gen2 storage design

```text
landing/
  customers/
  products/
  stores/
  sales/
control/
  customers.csv
  products.csv
  stores.csv
  sales.csv
metastore/
  (Unity Catalog managed storage)
```

- **Landing:** CSV extracts, written by ADF; Auto Loader consumes this location directly.
- **Control:** One watermark CSV per table with a `watermark` header and last successfully extracted timestamp.
- **Metastore:** Managed storage for the Unity Catalog and its managed tables. It is not an ingestion folder.

## ADF incremental ingestion

The project includes an initial load pipeline and an automatic incremental pipeline, `PL_MySQL_Auto_Incremental_Load`. Its sequential `ForEach_Table` processes `customers`, `products`, `stores`, and `sales`.

```mermaid
flowchart TD
    START[Daily ADF trigger] --> LOOP[Sequential ForEach table]
    LOOP --> OLD[Read old watermark from ADLS control]
    OLD --> NEW[Get MAX updated_at from MySQL]
    NEW --> CHECK{New watermark greater than old?}
    CHECK -->|Yes| COPY[Copy interval of changed rows to landing]
    COPY -->|Success| SAVE[Write new watermark]
    CHECK -->|No| SKIP[Skip copy]
    SAVE --> MORE{More tables?}
    SKIP --> MORE
    MORE -->|Yes| LOOP
    MORE -->|No| DBX[Run JOB_Retail_Medallion]
```

Each table is extracted using an exclusive lower and inclusive upper watermark boundary, equivalent to:

```sql
SELECT *
FROM products
WHERE updated_at > :old_watermark
  AND updated_at <= :new_watermark;
```

The upper watermark is the maximum source `updated_at` obtained before extraction. The watermark is advanced only after the corresponding landing copy succeeds. The landing dataset uses a run-specific batch identifier so individual extraction batches can be distinguished.

Pipeline activities:

1. `Set_Current_Table`
2. `Lookup_Old_Watermark` and `Set_Old_Watermark`
3. `Lookup_New_Watermark` and `Set_New_Watermark`
4. `Check_New_Data`
5. `Copy_Incremental_Data` and `Update_Watermark` when new records exist
6. `Run_Databricks_Job` after successful completion of the entire ForEach activity

When no source records changed, ADF skips copying those tables. The downstream job is still executed once after the loop succeeds, allowing it to process previously landed but unprocessed files.

## Databricks Medallion architecture

The Lakeflow pipeline is `PL_Retail_Medallion` and is run by the Databricks job `JOB_Retail_Medallion`. Unity Catalog organizes the pipeline's tables within `retail_catalog.bronze`, `retail_catalog.silver`, and `retail_catalog.gold`.

| Layer | Purpose | Implementation |
|---|---|---|
| Bronze | Preserve raw source rows | Auto Loader (`cloudFiles`) reads new CSV files from ADLS landing, streaming tables |
| Silver | Produce reliable business data | Data cleansing, type conversions and Lakeflow AUTO CDC transformations |
| Gold | Provide analytics-ready data | Materialized views for a star schema and daily sales summaries |

Auto Loader tracks discovered and processed files through streaming state. Lakeflow manages that state for its streaming datasets. Regular triggered updates process new input; routine execution does not require a full refresh or resetting checkpoints.

### Slowly changing dimensions and change processing

| Entity | Strategy | Example |
|---|---|---|
| Customers | SCD Type 2 | A customer relocation creates a new version while retaining earlier history |
| Products | SCD Type 1 | A product price update replaces the current dimension value |
| Stores | SCD Type 1 | Updated store information replaces the current dimension value |
| Sales | Upsert | A distinct sale ID represents a new sale; changed versions of that ID can be applied |

### Gold star schema

```mermaid
flowchart TD
    C[dim_customer] --> F[fact_sales]
    P[dim_product] --> F
    S[dim_store] --> F
    D[dim_date] --> F
    F --> A[daily_sales_summary]
```

Gold objects:

- `retail_catalog.gold.fact_sales`
- `retail_catalog.gold.dim_customer`
- `retail_catalog.gold.dim_product`
- `retail_catalog.gold.dim_store`
- `retail_catalog.gold.dim_date`
- `retail_catalog.gold.daily_sales_summary`

## Power BI

Power BI connects to the Databricks SQL warehouse and imports Gold-layer tables. The report's source-controlled Power BI Project (`.pbip`) separates report and semantic model definitions from the local data cache. The report can be used to analyze sales, categories, stores, customers and time trends. Power BI Service refresh is manual by design for this version of the project; automated refresh was deliberately deferred.

## Repository layout

```text
azure-retail-data-engineering/
  adf/
    pipeline/
    dataset/
    linkedService/
    trigger/
    integrationRuntime/
  databricks/
    PL_Retail_Medallion/
      transformations/
        bronze.py
        silver.py
        gold.py
    resources/
      retail_pipeline.pipeline.yml
      retail_job.job.yml
  mysql/
    create_tables.sql
    daily_load.py
    requirements.txt
    README.md
  powerbi/
    Retail_Analytics.pbip
    Retail_Analytics.Report/
    Retail_Analytics.SemanticModel/
  .gitignore
  README.md
```

ADF's collaboration branch is `main`; `adf_publish` is the deployment-template branch. Databricks source code is managed in a Git folder. The resource YAML files are configuration snapshots, not a validated or deployed automation bundle. The Power BI project is also tracked in Git. Actual directory names may depend on ADF-generated files and the names chosen when saving workspace assets.

## Reproduce the environment

### Prerequisites

- MySQL 8.0 and Python with access to the source database.
- Azure subscription with ADLS Gen2, Azure Data Factory, Azure Databricks, a configured Unity Catalog and a SQL warehouse.
- A working self-hosted integration runtime on the MySQL PC.
- Power BI Desktop and an authorized Power BI Service account, if publishing the report.

### 1. Configure MySQL and the synthetic generator

Run `mysql/create_tables.sql` as an authorized MySQL administrator on a new environment. Create an appropriately scoped `retail_user` for data generation and a separate read-only `adf_user` for extraction. Set their passwords outside the repository. Populate the initial synthetic source data before running the daily generator (the schema script creates empty tables; the original initial-data generator is not included in the files supplied so far).

From the repository root, install the generator's dependencies:

```bash
python -m pip install -r mysql/requirements.txt
python -m keyring set RetailMySQL retail_user
python mysql/daily_load.py
```

For non-default database settings, `daily_load.py` accepts `--host`, `--port`, `--user`, and `--database`. It stores no passwords in source code.

### 2. Configure ADLS and ADF

Create `landing`, `control`, and `metastore` containers. Set up ADF managed identity permissions for the landing and control paths and the MySQL linked service through SHIR. Configure the ADF linked services with your own workspace, storage account and database settings. Run the initial extraction before enabling incremental ingestion. Initialize each control CSV to the timestamp of the last successfully extracted row for that table. Check CSV headers, formats, and landing paths against the Databricks ingestion configuration.

### 3. Configure Databricks

Configure Unity Catalog with managed storage and the external location for landing. Create or configure `retail_catalog` and the three schemas. Use the existing pipeline configurations and transformation files as a reference. Replace environment-specific source paths and grant the pipeline identity the required storage and catalog permissions. Set up `JOB_Retail_Medallion` with the pipeline task, and configure ADF to execute that job after ingestion. Keep normal runs incremental; do not perform a full refresh unless intentionally rebuilding the pipeline.

### 4. Configure the report

Open the PBIP project in Power BI Desktop. Configure its Databricks SQL warehouse connection using your own server hostname, HTTP path and authorized credentials, refresh the imported data and review the report. Publish to Power BI Service if desired. Refresh the service semantic model manually when Gold data changes.

## Day-to-day execution

| Step | Execution | Schedule |
|---|---|---|
| Generate source data | Manual Python script | Whenever a new synthetic batch is needed |
| Incremental ingestion | ADF `TR_Daily_Retail_Load` | Daily, 07:30 IST |
| Medallion update | ADF triggers Databricks job | After successful ingestion of all tables |
| Power BI semantic model refresh | Manual refresh | After Gold data has updated |

The local PC must be online with MySQL and SHIR running at the ingestion time. To run sooner, use the published pipeline's **Trigger now** option. A missed ADF run can extract pending changes on the next successful execution, subject to the watermark limitations below.

## Verification and monitoring

- **MySQL:** check `daily_load_log` and source counts before and after a synthetic batch. A second successful invocation for the same day should skip generation.
- **ADF:** check `ForEach_Table` and `Run_Databricks_Job` in Monitor. Review each copy activity's row count and compare the watermark in control with the captured source maximum.
- **ADLS:** confirm a new batch file appears for changed tables, and unchanged tables are skipped.
- **Databricks:** check the Lakeflow job run and pipeline event log; validate incremental updates and SCD history.
- **Power BI:** refresh the semantic model manually and confirm new sales appear in the report.

Example validation queries in Databricks SQL:

```sql
SHOW TABLES IN retail_catalog.gold;
SELECT COUNT(*) FROM retail_catalog.gold.fact_sales;
SELECT * FROM retail_catalog.gold.daily_sales_summary LIMIT 10;
```

## Engineering considerations

- **Incremental rather than full source reload:** timestamps and bounded extraction intervals reduce transferred data; Auto Loader handles incremental file discovery.
- **Idempotency:** the daily generator commits each logical date at most once. If the landing copy succeeds but the watermark update fails, replay can create duplicate landing data; the current ADF design is not an end-to-end exactly-once guarantee.
- **Timestamp boundary:** source timestamps have second-level precision. Late-arriving changes, concurrent transactions at the same timestamp and null timestamps can be missed by a strict timestamp watermark. A production implementation should use a durable change stream or overlap windows with deduplication and reconciliation. Source hard deletes are not captured by this approach.
- **Security:** use managed identities where configured, scoped access, Unity Catalog grants, and Keyring. Never commit passwords, storage account keys, Git or Databricks tokens, database dumps, or Power BI data caches.
- **Cost:** scheduled Databricks updates and Power BI refreshes can start compute resources; use appropriate job frequency and SQL warehouse auto-stop settings.
- **Deployment:** Git version control and live deployment are different. Review and publish ADF changes from its collaboration branch. Pull Git changes into the Databricks workspace and validate normal runs. Do not deploy the YAML snapshots as a bundle without converting paths, parameters and resource dependencies and binding existing resources.

## Future enhancements

- Include an initial synthetic data generator for a completely reproducible fresh source database.
- Use Declarative Automation Bundles and GitHub Actions for validated Databricks CI/CD; configure ADF deployment automation.
- Add infrastructure as code (Bicep or Terraform), test and production environments, and automated secret provisioning.
- Introduce data-quality expectations, automated reconciliation, retry and alerting policies, and stronger change-tracking semantics.
- Optionally schedule Python generation and trigger Power BI refresh after Gold processing succeeds.

## Skills demonstrated

Azure Data Factory orchestration, hybrid connectivity, incremental watermarks, ADLS Gen2, streaming ingestion, Auto Loader, Delta Lake, Lakeflow pipelines, Medallion architecture, Unity Catalog, SCD Types 1 and 2, dimensional modeling, Power BI, Git and source control.
