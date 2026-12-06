# Northwind OLTP → OLAP Analytics Pipeline

An end-to-end analytics engineering project that turns Northwind's transactional MySQL database into a trusted Snowflake analytics layer, with automated ELT, dbt modeling, data-aware Airflow orchestration, RBAC, and a business-facing Streamlit dashboard.

![Architecture](readme%20images/archticture.png)

## Highlights

- **End-to-end ELT:** MySQL → dlt → S3 (Parquet) → Snowflake RAW → dbt marts/OBTs → Streamlit.
- **Analytics-ready modeling:** staging, dimensions, facts, and business OBT views built with dbt.
- **Data-aware orchestration:** Airflow ingestion emits a `RAW_LOADED` asset; transform runs when fresh data lands.
- **Security by design:** Snowflake RBAC (`LOADER`, `TRANSFORMER`, `REPORTER`) + key-pair auth; dashboard runs as `REPORTER`.
- **Real business answers:** dashboard and SQL results answer sales and inventory questions from curated marts.
- **Reproducible local setup:** Dockerized MySQL/Adminer, scripted Snowflake infra, dbt project, and runnable dashboard.

## Table of Contents

- [Problem Statement](#problem-statement)
- [Architecture](#architecture)
- [Tech Stack and Why](#tech-stack-and-why)
- [Data Model](#data-model)
- [Business Questions Answered](#business-questions-answered-with-actual-query-results)
- [Dashboard](#dashboard)
- [Data Quality, Testing, and Contracts](#data-quality-testing-and-contracts)
- [Security and RBAC](#security-and-rbac)
- [Setup Instructions](#setup-instructions)
- [Airflow and dbt Docs](#airflow-and-dbt-docs)
- [Project Structure](#project-structure)
- [Lessons Learned](#lessons-learned)
- [Future Improvements](#future-improvements)
- [Documentation](#documentation)

## Problem Statement

Northwind's reporting runs directly on an OLTP MySQL database. That works for transactions, but it breaks down for analytics:

| Pain Point | Impact |
|---|---|
| Reporting queries hit OLTP tables | Analytical workloads compete with operational transactions |
| No modeled analytics layer | Metrics are inconsistent and hard to reuse |
| Limited historical/snapshot design | Trend and inventory-health analysis is difficult |
| Weak access boundaries | Analysts risk exposure to raw operational data |
| Manual refresh workflow | Stale data, fragile handoffs, poor observability |

**Goal:** deliver a modern ELT pipeline that lands raw data safely, transforms it into trusted marts, enforces least-privilege access, and exposes decision-ready KPIs.

## Architecture

```text
MySQL (OLTP, Docker)
   -> dlt (extract/load, incremental where possible)
   -> S3 (raw Parquet landing)
   -> Snowflake RAW_DB.NORTHWIND
   -> dbt (staging -> dims/facts -> marts/OBT views)
   -> Streamlit dashboard (REPORTER role, ANALYTICS_DB.MARTS only)

Airflow orchestrates the flow.
Ingestion DAG emits RAW_LOADED (Airflow Asset) -> Transform DAG runs on data arrival (no cron-offset race).
```

### Data Flow

1. **Source (MySQL):** Northwind OLTP schema and seed data run locally in Docker (`mysql/`, `docker-compose.yml`).
2. **Extract/Load (dlt):** `ingestion/pipeline.py` pulls source tables and lands raw data for replayable loads.
3. **Raw Landing (S3):** Parquet files provide a durable, cost-efficient landing zone.
4. **Warehouse (Snowflake):** raw data lands in `RAW_DB`; analytics models are built in `ANALYTICS_DB`.
5. **Transform (dbt):** staging standardizes source data; marts produce dimensions, facts, and OBT views for BI.
6. **Orchestrate (Airflow):** ingestion and transform are decoupled DAGs connected by an Airflow Asset (`RAW_LOADED`) for data-aware scheduling.
7. **Serve (Streamlit):** `dashboard/app.py` queries only `ANALYTICS_DB.MARTS` using the `REPORTER` role.

### Pipeline Route Map

![Pipeline Route Map](<readme images/northwind_route_map (1).gif>)

## Tech Stack and Why

| Layer | Tool | Why it was chosen |
|---|---|---|
| Source OLTP | MySQL 8 + Docker | Realistic transactional source; reproducible local environment |
| Extraction / Load | dlt | Python-native ELT ingestion, simple pipeline code, incremental loading support |
| Raw landing | Amazon S3 + Parquet | Durable/replayable raw layer; columnar storage for efficient downstream loading |
| Warehouse | Snowflake | Separation of compute/storage, strong SQL analytics performance, RBAC, query history |
| Transformation | dbt Core | Versioned SQL models, tests, lineage/docs, macros, contracts, dev/prod targets |
| Orchestration | Airflow 2 (Docker Compose) + BashOperator | Reliable scheduling/retries/logs; data-aware triggering via Assets |
| BI | Streamlit + Plotly | Lightweight Python dashboard with direct Snowflake access and fast iteration |
| Access control | Snowflake RBAC + RSA key-pair auth | Least-privilege service access without password-based automation |
| CI/CD | GitHub Actions | Automated checks/workflow foundation for quality and deployment |
| Containerization | Docker Compose | One-command local infrastructure for source DB and Airflow services |

## Data Model

### Source OLTP ERD (Northwind)

![Northwind OLTP ERD](readme%20images/northwind-oltp-erd.png)

### Analytics Model (OLAP)

![Northwind OLAP Model](readme%20images/northwind%20olap.png)

### Modeling Layers

| Layer | Schema | Purpose | Examples |
|---|---|---|---|
| Raw | `RAW_DB.NORTHWIND` | Source-aligned landed data | dlt-loaded source tables |
| Staging | `ANALYTICS_DB.STAGING` | Cleaned, typed, renamed models | `stg_northwind__orders`, `stg_northwind__products` |
| Marts | `ANALYTICS_DB.MARTS` | BI-ready dimensions/facts/OBTs | `dim_*`, `fct_*`, `obt_*` |

### Key Marts

- **Dimensions:** `dim_customer`, `dim_product`, `dim_employee`, `dim_shipper`, `dim_supplier`, `dim_date_calendar`, and role-playing date views.
- **Facts:** `fct_sales_transaction` (sales line grain), `fct_order_lifecycle` (order lifecycle), `fct_inventory_snapshot` (inventory snapshot).
- **OBTs (dashboard-facing):** `obt_sales_overview`, `obt_product_inventory`, `obt_customer_reporting`.

## Business Questions Answered (with Actual Query Results)

The marts and dashboard are designed around business questions, not just charts. Results below are actual Snowflake query outputs (role: `REPORTER`, schema: `ANALYTICS_DB.MARTS`).

### Sales Overview

**KPIs (actual):**

| TOTAL_NET_SALES | ORDERS | CUSTOMERS |
|---:|---:|---:|
| 68141.00 | 40 | 15 |

**Q1. Is revenue growing or declining over time?**

| ORDER_YEAR | ORDER_MONTH | NET_SALES | ORDERS |
|---:|---:|---:|---:|
| 2006 | 1 | 3836.00 | 4 |
| 2006 | 2 | 2242.00 | 3 |
| 2006 | 3 | 32610.00 | 8 |
| 2006 | 4 | 19357.00 | 13 |
| 2006 | 5 | 1789.00 | 4 |
| 2006 | 6 | 8307.00 | 8 |

**Answer:** Revenue is volatile. March 2006 is the peak month ($32,610), followed by a sharp drop in May ($1,789) and partial recovery in June ($8,307).

**Q2. Which products drive the most revenue?**

| PRODUCT_NAME | PRODUCT_CATEGORY | NET_SALES | UNITS |
|---|---|---:|---:|
| Northwind Traders Coffee | Beverages | 29900.00 | 650 |
| Northwind Traders Beer | Beverages | 6818.50 | 487 |
| Northwind Traders Marmalade | Jams, Preserves | 3240.00 | 40 |
| Northwind Traders Mozzarella | Dairy (source category value issue) | 3132.00 | 90 |
| Northwind Traders Clam Chowder | Soups | 2799.90 | 290 |

**Answer:** Coffee is the clear revenue driver ($29.9k). Beverages dominate top sales. The Mozzarella category also surfaced a source data-quality issue to clean in staging.

**Q3. Who are the best customers?**

| CUSTOMER_COMPANY | CUSTOMER_COUNTRY | NET_SALES | ORDERS |
|---|---|---:|---:|
| Company BB | USA | 15433.00 | 3 |
| Company G | USA | 13800.00 | 1 |
| Company F | USA | 8007.50 | 5 |
| Company D | USA | 4949.00 | 4 |
| Company H | USA | 4683.00 | 5 |

**Answer:** Company BB is the top customer by net sales ($15.4k), with top customers concentrated in the USA in this dataset.

### Product Inventory

**Q4. Which products need reorder now (latest snapshot)?**

| PRODUCT_NAME | PRODUCT_CATEGORY | UNITS_IN_STOCK | REORDER_LEVEL | LIST_PRICE |
|---|---|---:|---:|---:|
| Northwind Traders Vegetable Soup | Soups | 0 | 100 | 2 |
| Northwind Traders Chicken Soup | Soups | 0 | 100 | 2 |
| Northwind Traders Hot Cereal | Cereal | 0 | 50 | 5 |
| Northwind Traders Crab Meat | Canned Meat | 0 | 30 | 18 |
| Northwind Traders Smoked Salmon | Canned Meat | 0 | 30 | 4 |

**Answer:** Multiple SKUs are at zero stock and below reorder level. Crab Meat has the highest list price among the shown risks and should be prioritized for reorder review.

## Dashboard

The Streamlit dashboard (`dashboard/app.py`) connects as **REPORTER** and reads only `ANALYTICS_DB.MARTS` OBTs.

- **Sales Overview tab:** revenue trend, order volume, category mix, top products/customers/countries, rep performance, discount impact.
- **Product Inventory tab:** inventory value, reorder risk, stock health, and snapshot trend.
- **RBAC proof panel:** runs a blocked query against `RAW_DB.NORTHWIND.ORDERS` to demonstrate least-privilege access.

### Sales Overview
![Sales Dashboard](readme%20images/sales%20dashborad.png)

### Product Inventory
![Product Inventory Dashboard](readme%20images/product%20dashboard.png)

## Data Quality, Testing, and Contracts

- **dbt tests:** schema/data tests for model quality (e.g., uniqueness, not-null, relationships, custom checks in `dbt_modeling/tests/`).
- **Model contracts:** marts use enforced contracts (`contract.enforced: true`) so schema drift fails early.
- **Layered modeling:** staging isolates source cleaning/casting; marts expose stable business-facing entities.
- **Operational checks:** ingestion reconciliation compares source vs loaded counts (Airflow ingestion DAG).
- **Observability hooks:** Airflow task failure callback support (`SLACK_WEBHOOK_URL` when configured).

## Security and RBAC

Snowflake access is role-based (see `infra/snowflake/03_roles_rbac.sql`):

| Role | Intended Access |
|---|---|
| `LOADER` | Write raw landed data into `RAW_DB` |
| `TRANSFORMER` | Read raw, build/transform in `ANALYTICS_DB` / `DEV_DB` |
| `REPORTER` | Read-only access to `ANALYTICS_DB.MARTS` |

**Why it matters:** BI users and the dashboard can answer business questions without access to raw/staging operational data.

## Setup Instructions

### Prerequisites

- Docker Desktop / Docker Compose
- Python 3.10+
- Snowflake account
- AWS S3 bucket + credentials
- (Optional) Astronomer CLI / Docker-based Airflow runtime

### 1. Clone and configure environment

```bash
git clone <your-repo-url>
cd "northwind project"
cp .env.example .env
```

Fill `.env` with your MySQL, AWS, and Snowflake values. **Never commit real secrets**.

### 2. Start the MySQL source

```bash
docker compose up -d
```

Adminer: `http://localhost:8081`  
Server: `mysql` | User: `northwind` | Password: `northwind` | DB: `northwind`

### 3. Provision Snowflake

Run SQL scripts in order (Snowflake worksheet / SnowSQL):

```text
infra/snowflake/01_databases.sql
infra/snowflake/02_warehouses.sql
infra/snowflake/03_roles_rbac.sql
infra/snowflake/04_storage_integration.sql
infra/snowflake/05_file_format_stage.sql
... (remaining scripts as needed)
```

Or use Terraform in `infra/terraform/`.

### 4. Install Python dependencies

```bash
python -m venv dbt-env
# Windows PowerShell
.\dbt-env\Scripts\Activate.ps1
pip install -r requirements.txt
pip install -r airflow/requirements.txt
pip install -r dashboard/requirements.txt
```

### 5. Run ingestion (dlt: MySQL -> S3)

```bash
python ingestion/pipeline.py
```

### 6. Configure dbt and build models

Create/update `~/.dbt/profiles.yml` (profile: `dbt_modeling`) with `dev` and `prod` targets.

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

Run dbt:

```bash
cd dbt_modeling
dbt debug
dbt build --exclude package:dbt_project_evaluator
# or build marts + upstream deps only
dbt run --select +path:models/marts --exclude package:dbt_project_evaluator
dbt test
```

### 7. Run Airflow (optional orchestration)

```bash
cd airflow
docker compose up -d --build
```

Airflow UI: `http://localhost:8080` (local default: `admin` / `admin`)

### 8. Run the dashboard

Set REPORTER environment variables (or `.env`):

```env
SNOWFLAKE_ACCOUNT=<account>
SNOWFLAKE_USER=REPORTER_USER
SNOWFLAKE_PRIVATE_KEY_PATH=./snowflake_keys/reporter_rsa_key.p8
SNOWFLAKE_WAREHOUSE=TRANSFORM_WH
SNOWFLAKE_SCHEMA=MARTS
```

Run:

```bash
.\dbt-env\Scripts\streamlit.exe run dashboard/app.py
```

## Airflow and dbt Docs

### Generate dbt docs

```bash
cd dbt_modeling
dbt docs generate
dbt docs serve
```

### Airflow

```bash
cd airflow
docker compose up -d --build
# open http://localhost:8080
```

**Recommended screenshots to add to `readme images/`:**
- `airflow_dags.png` (ingestion + transform DAGs)
- `airflow_asset_lineage.png` (`RAW_LOADED` asset lineage)
- `dbt_docs_lineage.png` (dbt lineage graph)
- `dbt_docs_model.png` (model/column documentation page)

## Project Structure

```text
northwind project/
├── airflow/                 # Airflow DAGs, Docker Compose, callbacks/include
├── dashboard/               # Streamlit dashboard (REPORTER role)
├── dbt_modeling/            # dbt project (staging, marts, tests, macros)
├── docs/                    # Architecture, data dictionary, cost analysis
├── ingestion/               # dlt pipeline (MySQL -> S3)
├── infra/
│   ├── snowflake/           # Snowflake DDL/RBAC scripts
│   └── terraform/           # Terraform (optional IaC)
├── mysql/                   # MySQL init + data generation scripts
├── readme images/           # README screenshots/diagrams
├── scripts/                 # Utility scripts
├── docker-compose.yml       # Local MySQL + Adminer
└── .env.example             # Environment variable template
```

## Lessons Learned

- **Schema/target discipline matters:** building to the wrong dbt target can create valid models in the wrong schema; explicit prod/dev profiles prevent confusion.
- **Future grants are not retroactive:** new dbt-built views were invisible to `REPORTER` until `GRANT SELECT ON ALL VIEWS ...` was applied.
- **Data-aware orchestration is cleaner than cron offsets:** Airflow Assets remove fragile timing dependencies between ingestion and transform.
- **RBAC should be demonstrable:** a live blocked-query check in the dashboard proves least privilege.
- **Warehouse context matters in Snowflake:** sessions can fail with “No active warehouse selected” unless the app explicitly sets/uses a warehouse.
- **Data type mismatches surface in BI:** Snowflake `Decimal` values required normalization before Python/Plotly calculations.
- **Data quality issues appear downstream:** a dirty category value in top products showed why staging cleanup/tests are essential.

## Future Improvements

- Add Airflow/dbt docs screenshots to `readme images/` for full visual documentation.
- Expand CI to run dbt compile/test and Python lint checks on pull requests.
- Add automated freshness checks and Slack alert wiring in deployed Airflow.
- Add dashboard filters (date range, category, country) and cached query metrics.
- Publish cost analysis with real `QUERY_HISTORY`/warehouse credit breakdown.

## Documentation

- [Architecture](docs/architecture.md)
- [Data Dictionary](docs/data_dictionary.md)
- [Cost Analysis](docs/cost_analysis.md)
