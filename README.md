# Northwind Analytics Engineering Pipeline

**From transactional MySQL data to analytics-ready Snowflake models and business insights.**

An end-to-end ELT project that transforms the Northwind OLTP database into a governed analytics layer. The pipeline uses **dlt** to ingest data, **Amazon S3** as a Parquet landing zone, **Snowflake** as the cloud data warehouse, **dbt** for dimensional modeling, **Apache Airflow** for data-aware orchestration, and **Streamlit** for business reporting.

![Project architecture](<readme images/archticture.png>)

## Project at a Glance

| Area | Implementation |
|---|---|
| Source system | MySQL 8 (Northwind OLTP) |
| Ingestion | dlt (Python) |
| Landing storage | Amazon S3 (Parquet) |
| Data warehouse | Snowflake |
| Transformation | dbt Core |
| Orchestration | Apache Airflow 2 |
| Analytics interface | Streamlit + Plotly |
| Security | Snowflake RBAC + RSA key-pair authentication |

## Highlights

- **End-to-end ELT:** MySQL → dlt → Amazon S3 → Snowflake → dbt → Streamlit.
- **Layered analytics modeling:** source-aligned raw data, standardized staging models, dimensional facts and dimensions, and dashboard-facing OBT views.
- **Data-aware orchestration:** the ingestion DAG publishes the `RAW_LOADED` Airflow Asset; the transformation DAG is triggered when fresh data is available.
- **Least-privilege access:** separate Snowflake `LOADER`, `TRANSFORMER`, and `REPORTER` roles, with the dashboard connecting through `REPORTER`.
- **Data quality controls:** dbt tests, enforced model contracts, and ingestion row-count reconciliation.
- **Business-focused output:** sales performance and inventory-health analysis backed by curated Snowflake marts.
- **Reproducible development setup:** Docker Compose, infrastructure SQL, dbt models, Airflow DAGs, and a runnable dashboard.

## Table of Contents

- [Business Problem](#business-problem)
- [Solution Architecture](#solution-architecture)
  - [End-to-End Data Flow](#end-to-end-data-flow)
  - [Pipeline Route Map](#pipeline-route-map)
- [Technology Stack](#technology-stack)
- [Data Model](#data-model)
  - [Source OLTP Model](#source-oltp-model)
  - [Analytics Model](#analytics-model)
  - [Modeling Layers](#modeling-layers)
  - [Core Marts](#core-marts)
- [Business Insights](#business-insights)
- [Streamlit Dashboard](#streamlit-dashboard)
- [Data Quality and Reliability](#data-quality-and-reliability)
- [Security and Access Control](#security-and-access-control)
- [Getting Started](#getting-started)
- [Airflow and dbt Documentation](#airflow-and-dbt-documentation)
- [Repository Structure](#repository-structure)
- [Roadmap](#roadmap)
- [Project Documentation](#project-documentation)

---

## Business Problem

The Northwind database is designed for transactional workloads. Running analytical reports directly against its OLTP tables creates several limitations:

| Challenge | Business impact |
|---|---|
| Reporting queries run against operational tables | Analytics workloads compete with transactional activity. |
| No centralized, modeled analytics layer | Metric definitions become inconsistent and difficult to reuse. |
| Limited historical and snapshot modeling | Trend analysis and inventory-health monitoring become harder. |
| Insufficient access boundaries | Reporting users may receive more access to operational data than they need. |
| Manual or time-based refresh dependencies | Reports can become stale, and pipeline handoffs become fragile. |

**Project objective:** build a reliable ELT workflow that moves source data into a cloud warehouse, turns it into trusted business models, applies role-based access control, and makes the resulting insights available through a reporting dashboard.

## Solution Architecture

The pipeline separates ingestion, storage, transformation, orchestration, and reporting so that each stage has a clear responsibility.

```text
┌──────────────────────┐
│   MySQL (Northwind)  │
│      OLTP source     │
└──────────┬───────────┘
           │
           ▼
┌──────────────────────┐
│      dlt / Python    │
│   Extract and load   │
└──────────┬───────────┘
           │
           ▼
┌──────────────────────┐
│   Amazon S3 /        │
│   Parquet landing    │
└──────────┬───────────┘
           │
           ▼
┌──────────────────────┐
│  Snowflake RAW_DB    │
│  NORTHWIND schema    │
└──────────┬───────────┘
           │
           ▼
┌──────────────────────┐
│       dbt Core       │
│ staging → marts      │
│ dims / facts / OBTs  │
└──────────┬───────────┘
           │
           ▼
┌──────────────────────┐
│  Streamlit + Plotly  │
│  REPORTER role only  │
└──────────────────────┘

Airflow coordinates ingestion and transformation.
The ingestion DAG publishes the RAW_LOADED Asset; the transform DAG
runs when that Asset is updated.
```

### End-to-End Data Flow

1. **Source — MySQL:** the Northwind OLTP schema and seed data run locally in Docker using `mysql/` and the root `docker-compose.yml`.
2. **Ingestion — dlt:** `ingestion/pipeline.py` extracts source tables and loads them for repeatable ingestion.
3. **Landing zone — Amazon S3:** source data is stored as Parquet files, providing a durable raw-data layer.
4. **Warehouse — Snowflake:** landed data is available in `RAW_DB.NORTHWIND`; analytics models are built in `ANALYTICS_DB`.
5. **Transformation — dbt:** staging models clean, type, and standardize source data. Downstream models build dimensions, facts, and OBT views.
6. **Orchestration — Airflow:** separate ingestion and transformation DAGs are connected through the `RAW_LOADED` Airflow Asset, allowing data-aware scheduling instead of relying on a fixed cron offset.
7. **Consumption — Streamlit:** `dashboard/app.py` reads dashboard-facing models in `ANALYTICS_DB.MARTS` using the Snowflake `REPORTER` role.

### Pipeline Route Map

![Northwind pipeline route map](<readme images/northwind_route_map (1).gif>)

## Technology Stack

| Layer | Technology | Role in the project |
|---|---|---|
| Source OLTP | MySQL 8 + Docker | Transactional source database and reproducible local environment. |
| Extraction and loading | dlt | Python-based ELT ingestion with incremental-loading support. |
| Raw landing | Amazon S3 + Parquet | Durable landing area for replayable, columnar source files. |
| Data warehouse | Snowflake | Cloud analytics warehouse with separate compute and storage, query history, and RBAC. |
| Transformation | dbt Core | Version-controlled SQL transformations, tests, documentation, macros, contracts, and development/production targets. |
| Orchestration | Apache Airflow 2 + Docker Compose + BashOperator | DAG scheduling, retries, logs, and data-aware triggering through Assets. |
| BI and visualization | Streamlit + Plotly | Python dashboard for business-facing analytics. |
| Security | Snowflake RBAC + RSA key-pair authentication | Role-based, least-privilege access for automated services and reporting. |
| CI/CD foundation | GitHub Actions | Workflow foundation for automated project checks and deployment. |
| Local infrastructure | Docker Compose | Containerized MySQL/Adminer and Airflow services. |

## Data Model

The project separates the source-oriented OLTP schema from the analytics-oriented dimensional model.

### Source OLTP Model

![Northwind OLTP entity relationship diagram](<readme images/northwind-oltp-erd.png>)

### Analytics Model

![Northwind OLAP model](<readme images/northwind olap.png>)

### Modeling Layers

| Layer | Snowflake location | Purpose | Examples |
|---|---|---|---|
| Raw | `RAW_DB.NORTHWIND` | Source-aligned data loaded by dlt. | Landed Northwind source tables. |
| Staging | `ANALYTICS_DB.STAGING` | Cleaned, typed, and renamed representations of source data. | `stg_northwind__orders`, `stg_northwind__products` |
| Marts | `ANALYTICS_DB.MARTS` | Business-facing dimensions, facts, and OBT views for reporting. | `dim_*`, `fct_*`, `obt_*` |

### Core Marts

| Model type | Models | Purpose / grain |
|---|---|---|
| Dimensions | `dim_customer`, `dim_product`, `dim_employee`, `dim_shipper`, `dim_supplier`, `dim_date_calendar`, and role-playing date views | Descriptive entities and reusable analytical context. |
| Facts | `fct_sales_transaction`, `fct_order_lifecycle`, `fct_inventory_snapshot` | Sales line transactions, order lifecycle, and inventory snapshots. |
| OBT views | `obt_sales_overview`, `obt_product_inventory`, `obt_customer_reporting` | Reporting-ready datasets consumed by the dashboard. |

## Business Insights

The marts are designed to answer operational and commercial questions, not simply to provide chart-ready tables. The figures below are the actual Snowflake query results included in this project, queried with the `REPORTER` role from `ANALYTICS_DB.MARTS`.

> **Data context:** these values describe the Northwind dataset used for this project; they are not live business metrics.

### Sales Overview

**Top-level KPIs**

| Total net sales | Orders | Customers |
|---:|---:|---:|
| 68,141.00 | 40 | 15 |

#### 1. Is revenue growing or declining over time?

| Year | Month | Net sales | Orders |
|---:|---:|---:|---:|
| 2006 | 1 | 3,836.00 | 4 |
| 2006 | 2 | 2,242.00 | 3 |
| 2006 | 3 | 32,610.00 | 8 |
| 2006 | 4 | 19,357.00 | 13 |
| 2006 | 5 | 1,789.00 | 4 |
| 2006 | 6 | 8,307.00 | 8 |

**What the results show:** revenue varies significantly across the reported months. March 2006 is the peak month at 32,610.00, followed by a sharp decrease in May and a partial recovery in June.

#### 2. Which products generate the most revenue?

| Product | Category | Net sales | Units |
|---|---|---:|---:|
| Northwind Traders Coffee | Beverages | 29,900.00 | 650 |
| Northwind Traders Beer | Beverages | 6,818.50 | 487 |
| Northwind Traders Marmalade | Jams, Preserves | 3,240.00 | 40 |
| Northwind Traders Mozzarella | Dairy (source category value issue) | 3,132.00 | 90 |
| Northwind Traders Clam Chowder | Soups | 2,799.90 | 290 |

**What the results show:** Coffee is the leading product in the displayed results, generating 29,900.00 in net sales. Beverages feature prominently among the top products. The Mozzarella category value also highlights a source-data quality issue identified for staging cleanup.

#### 3. Who are the highest-value customers?

| Customer | Country | Net sales | Orders |
|---|---|---:|---:|
| Company BB | USA | 15,433.00 | 3 |
| Company G | USA | 13,800.00 | 1 |
| Company F | USA | 8,007.50 | 5 |
| Company D | USA | 4,949.00 | 4 |
| Company H | USA | 4,683.00 | 5 |

**What the results show:** Company BB has the highest net sales in the displayed results, at 15,433.00. The top customers shown are based in the USA.

### Product Inventory

#### 4. Which products need to be reordered?

The following products have zero units in stock in the latest snapshot shown by the project query:

| Product | Category | Units in stock | Reorder level | List price |
|---|---|---:|---:|---:|
| Northwind Traders Vegetable Soup | Soups | 0 | 100 | 2 |
| Northwind Traders Chicken Soup | Soups | 0 | 100 | 2 |
| Northwind Traders Hot Cereal | Cereal | 0 | 50 | 5 |
| Northwind Traders Crab Meat | Canned Meat | 0 | 30 | 18 |
| Northwind Traders Smoked Salmon | Canned Meat | 0 | 30 | 4 |

**What the results show:** several products are at zero stock and below their reorder levels. Crab Meat has the highest list price among the products shown and is a candidate for priority reorder review.

## Streamlit Dashboard

The dashboard in `dashboard/app.py` connects to Snowflake with the **`REPORTER`** role and reads the reporting OBTs in `ANALYTICS_DB.MARTS`.

### Sales Overview

The Sales Overview tab presents:

- Revenue trends and order volume.
- Product-category mix and top products.
- Top customers and countries.
- Sales representative performance.
- Discount impact.

![Sales overview dashboard](<readme images/sales dashborad.png>)

### Product Inventory

The Product Inventory tab presents:

- Inventory value.
- Reorder risk and stock health.
- Inventory snapshot trends.

![Product inventory dashboard](<readme images/product dashboard.png>)

### RBAC Demonstration

The dashboard includes an RBAC proof panel that attempts to query `RAW_DB.NORTHWIND.ORDERS`. The query is expected to be blocked for the `REPORTER` role, demonstrating that dashboard access is restricted to the intended reporting layer.

## Data Quality and Reliability

The pipeline includes controls at multiple stages:

- **dbt tests:** uniqueness, not-null, relationship, and custom checks are defined in `dbt_modeling/tests/`.
- **Enforced model contracts:** marts use `contract.enforced: true` so unexpected schema changes fail during model execution.
- **Layered transformations:** staging models isolate source cleanup and casting, while marts expose stable business-facing entities.
- **Ingestion reconciliation:** the Airflow ingestion DAG compares source and loaded row counts.
- **Failure notifications:** Airflow task failure callbacks support Slack notifications when `SLACK_WEBHOOK_URL` is configured.

## Security and Access Control

Snowflake permissions are separated by responsibility. The role definitions are maintained in `infra/snowflake/03_roles_rbac.sql`.

| Role | Intended permissions |
|---|---|
| `LOADER` | Write landed source data into `RAW_DB`. |
| `TRANSFORMER` | Read raw data and build or transform models in `ANALYTICS_DB` and `DEV_DB`. |
| `REPORTER` | Read-only access to `ANALYTICS_DB.MARTS`. |

The Streamlit dashboard uses `REPORTER`, so reporting queries do not require direct access to raw or staging data. Automated Snowflake connections use RSA key-pair authentication rather than password-based automation.

## Getting Started

### Prerequisites

Before running the project, prepare:

- Docker Desktop with Docker Compose.
- Python 3.10 or later.
- A Snowflake account with permission to create the required databases, warehouses, roles, and integrations.
- An AWS account and S3 bucket, with the required credentials and access configuration.
- Astronomer CLI or a Docker-based Airflow runtime (optional, for orchestration).

### 1. Clone the repository and configure environment variables

```bash
git clone <your-repo-url>
cd "northwind project"
cp .env.example .env
```

Set the MySQL, AWS, and Snowflake values required by the project in `.env`. Keep real credentials and private keys out of source control; do not commit `.env` or secret files.

### 2. Start the MySQL source database

From the project root, run:

```bash
docker compose up -d
```

The local Adminer interface is available at `http://localhost:8081`.

| Setting | Local development value |
|---|---|
| Server | `mysql` |
| Username | `northwind` |
| Password | `northwind` |
| Database | `northwind` |

These are local development credentials; change them before using the configuration in any shared or production environment.

### 3. Provision Snowflake

Run the SQL scripts in order using a Snowflake worksheet or SnowSQL:

```text
infra/snowflake/01_databases.sql
infra/snowflake/02_warehouses.sql
infra/snowflake/03_roles_rbac.sql
infra/snowflake/04_storage_integration.sql
infra/snowflake/05_file_format_stage.sql
```

Run any additional scripts in the `infra/snowflake/` directory that are required by your environment. Alternatively, use the Terraform configuration in `infra/terraform/`.

### 4. Create a Python environment and install dependencies

The following commands use Windows PowerShell for environment activation:

```powershell
python -m venv dbt-env
.\dbt-env\Scripts\Activate.ps1
pip install -r requirements.txt
pip install -r airflow/requirements.txt
pip install -r dashboard/requirements.txt
```

### 5. Run the ingestion pipeline

After configuring the required MySQL, AWS, and dlt settings, run:

```bash
python ingestion/pipeline.py
```

This runs the dlt ingestion code that extracts data from MySQL and lands it in S3.

### 6. Configure dbt and build the models

Create or update `~/.dbt/profiles.yml` with a profile named `dbt_modeling` and the `dev` and `prod` targets. Replace the account and private-key placeholders with your Snowflake connection details.

```yaml
dbt_modeling:
  target: prod
  outputs:
    dev:
      type: snowflake
      account: <account>
      user: TRANSFORMER_USER
      role: TRANSFORMER
      private_key_path: <path-to-transformer_rsa_key.p8>
      warehouse: TRANSFORM_WH
      database: DEV_DB
      schema: NORTHWIND
      threads: 4
    prod:
      type: snowflake
      account: <account>
      user: TRANSFORMER_USER
      role: TRANSFORMER
      private_key_path: <path-to-transformer_rsa_key.p8>
      warehouse: TRANSFORM_WH
      database: ANALYTICS_DB
      schema: MARTS
      threads: 4
```

Validate the connection and build the project:

```bash
cd dbt_modeling
dbt debug
dbt build --exclude package:dbt_project_evaluator
```

To run the marts and their upstream dependencies instead:

```bash
dbt run --select +path:models/marts --exclude package:dbt_project_evaluator
dbt test
```

### 7. Start Airflow (optional)

From the project root:

```bash
cd airflow
docker compose up -d --build
```

Open the Airflow UI at `http://localhost:8080`. The local default credentials shown in the project configuration are `admin` / `admin`; use secure credentials for any non-local deployment.

### 8. Run the Streamlit dashboard

Set the following `REPORTER` connection values in the environment or in the appropriate local `.env` configuration:

```env
SNOWFLAKE_ACCOUNT=<account>
SNOWFLAKE_USER=REPORTER_USER
SNOWFLAKE_PRIVATE_KEY_PATH=./snowflake_keys/reporter_rsa_key.p8
SNOWFLAKE_WAREHOUSE=TRANSFORM_WH
SNOWFLAKE_SCHEMA=MARTS
```

From the project root, run:

```powershell
.\dbt-env\Scripts\streamlit.exe run dashboard/app.py
```

## Airflow and dbt Documentation

### Generate dbt documentation

From the project root:

```bash
cd dbt_modeling
dbt docs generate
dbt docs serve
```

### Open Airflow

From the project root:

```bash
cd airflow
docker compose up -d --build
```

Then open `http://localhost:8080` in your browser.

For a more complete visual walkthrough, consider adding these screenshots to `readme images/`:

- `airflow_dags.png` — ingestion and transformation DAGs.
- `airflow_asset_lineage.png` — lineage showing the `RAW_LOADED` Asset.
- `dbt_docs_lineage.png` — dbt model lineage graph.
- `dbt_docs_model.png` — dbt model and column documentation.

## Repository Structure

```text
northwind project/
├── airflow/                 # Airflow DAGs, Docker Compose, callbacks, and includes
├── dashboard/               # Streamlit dashboard (REPORTER role)
├── dbt_modeling/             # dbt project: staging, marts, tests, and macros
├── docs/                     # Architecture, data dictionary, and cost analysis
├── ingestion/                # dlt pipeline (MySQL → S3)
├── infra/
│   ├── snowflake/            # Snowflake DDL, stages, integrations, and RBAC scripts
│   └── terraform/            # Optional infrastructure as code
├── mysql/                    # MySQL initialization and data generation scripts
├── readme images/            # README diagrams, screenshots, and route map
├── scripts/                  # Utility scripts
├── docker-compose.yml        # Local MySQL and Adminer services
└── .env.example              # Environment variable template
```

## Roadmap

Potential next steps for the project include:

- Add screenshots of the Airflow DAGs, Asset lineage, and dbt documentation.
- Extend GitHub Actions to run dbt compilation/tests and Python linting on pull requests.
- Add automated source/model freshness checks and configure Slack alert delivery in the Airflow environment.
- Add dashboard filters for date range, product category, and country, along with query caching and performance metrics.
- Expand the cost analysis with actual Snowflake `QUERY_HISTORY` and warehouse-credit usage.

## Project Documentation

- [Architecture](docs/architecture.md)
- [Data Dictionary](docs/data_dictionary.md)
- [Cost Analysis](docs/cost_analysis.md)
