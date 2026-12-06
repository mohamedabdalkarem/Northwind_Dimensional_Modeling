# Northwind OLTP → OLAP Analytics Pipeline

A production-style analytics engineering project that migrates Northwind's legacy MySQL operational reporting into a Snowflake analytical warehouse, with automated ingestion, dbt modeling, Airflow orchestration, RBAC, and a Streamlit BI dashboard.

![Architecture](readme%20images/archticture.png)

## Problem Statement

Northwind's reporting runs directly on an OLTP MySQL database. This creates real operational and business risk:

- **Reporting slows operations:** analytical queries compete with transactional workloads.
- **No single source of truth:** metrics are hard to define consistently across teams.
- **Limited history:** the source schema is not designed for trend/snapshot analytics.
- **Weak access control:** analysts need business data, not raw operational tables.
- **Manual refreshes:** no reliable, observable, data-aware refresh pipeline.

**Goal:** build an end-to-end ELT pipeline that lands raw data safely, models it into analytics-ready marts, enforces role-based access, and answers business questions from trusted OBT/mart views.

## Architecture

```text
MySQL (OLTP, Docker)
   -> dlt (incremental extract, modified_at)
   -> S3 (raw Parquet landing)
   -> Snowflake RAW_DB.NORTHWIND
   -> dbt (staging -> dims/facts -> marts/OBT views)
   -> Streamlit dashboard (REPORTER role, ANALYTICS_DB.MARTS only)

Airflow orchestrates the flow.
Ingestion DAG emits RAW_LOADED (Airflow Asset) -> Transform DAG runs on data arrival (no cron-offset race).
```

### Data Flow

1. **Source (MySQL):** Northwind OLTP schema + seed CSV data in Docker (`mysql/`, `docker-compose.yml`).
2. **Extraction (dlt):** `ingestion/pipeline.py` extracts tables incrementally using `modified_at`; small/static dimensions can full-refresh.
3. **Landing (S3):** raw Parquet files partitioned for durable, replayable loads.
4. **Warehouse (Snowflake):** raw data lands in `RAW_DB`; dbt builds into `ANALYTICS_DB` (`STAGING`, `MARTS`, snapshots).
5. **Transformation (dbt):** staging cleans/casts; marts build dimensions, facts, and business-facing OBT views.
6. **Orchestration (Airflow):** ingestion and transform are separate DAGs connected by an Airflow Asset (`RAW_LOADED`) for data-aware scheduling.
7. **BI (Streamlit):** `dashboard/app.py` connects as `REPORTER` and reads only `ANALYTICS_DB.MARTS`.

### Pipeline Route Map

![Pipeline Route Map](<readme images/northwind_route_map (1).gif>)

## Tech Stack and Why

| Layer | Tool | Why this tool |
|---|---|---|
| Source OLTP | MySQL 8 (Docker) | Reproduces a realistic legacy transactional source; Docker makes setup repeatable. |
| Extraction / Load | dlt | Lightweight Python ELT ingestion with incremental cursor support (`modified_at`) and simple S3/Snowflake loading patterns. |
| Raw landing | Amazon S3 + Parquet | Cheap durable landing zone; Parquet is columnar/compressed and easy to replay/backfill. |
| Warehouse | Snowflake | Separates storage/compute, handles analytics concurrency, supports RBAC, warehouses, and query history for cost analysis. |
| Transformation | dbt Core | SQL-based modeling with tests, docs, lineage, macros, contracts, and environment targets (`dev`/`prod`). |
| Orchestration | Airflow 2 (Docker Compose) + BashOperator | Airflow handles scheduling/retries/observability; the transform DAG runs dbt in a dedicated venv; Assets provide data-aware triggering. |
| BI | Streamlit + Plotly | Fast pure-Python dashboard, easy Snowflake key-pair auth, deployable to Streamlit Community Cloud. |
| Infra / Access | Snowflake SQL + RSA key-pair auth | Explicit RBAC roles (`LOADER`, `TRANSFORMER`, `REPORTER`) and service-user key auth (no password/MFA for services). |
| CI/CD | GitHub Actions | Automates lint/test/deploy checks (project includes CI workflow structure). |
| Containerization | Docker Compose | One-command local MySQL + Adminer environment. |

## Data Model (ERD)

### Source OLTP ERD (Northwind)

![Northwind OLTP ERD](readme%20images/northwind-oltp-erd.png)

### Analytics Model (OLAP)

![Northwind OLAP Model](readme%20images/northwind%20olap.png)

### Modeling Layers

| Layer | Schema | Purpose | Examples |
|---|---|---|---|
| Raw | `RAW_DB.NORTHWIND` | Landed source data (as-ingested) | source tables from dlt/S3 |
| Staging | `ANALYTICS_DB.STAGING` | Cleaned/cast/renamed source-facing models | `stg_northwind__orders`, `stg_northwind__products` |
| Marts | `ANALYTICS_DB.MARTS` | Business dims/facts/OBTs for BI | `dim_*`, `fct_*`, `obt_*` |

### Key Marts

- **Dimensions:** `dim_customer`, `dim_product`, `dim_employee`, `dim_shipper`, `dim_supplier`, `dim_date_calendar`, role date views.
- **Facts:** `fct_sales_transaction` (sales line grain), `fct_order_lifecycle` (order lifecycle), `fct_inventory_snapshot` (inventory snapshot).
- **OBTs (dashboard-facing):** `obt_sales_overview`, `obt_product_inventory`, `obt_customer_reporting`.

## Business Questions Answered (with Actual Query Results)

The dashboard and marts answer real business questions. Results below are actual Snowflake query outputs (REPORTER role, `ANALYTICS_DB.MARTS`).

### Sales Overview

**KPIs (actual):**

| TOTAL_NET_SALES | ORDERS | CUSTOMERS |
|---:|---:|---:|
| 68141.00 | 40 | 15 |

**Q: Is revenue growing or declining over time?** (monthly net sales)

| ORDER_YEAR | ORDER_MONTH | NET_SALES | ORDERS |
|---:|---:|---:|---:|
| 2006 | 1 | 3836.00 | 4 |
| 2006 | 2 | 2242.00 | 3 |
| 2006 | 3 | 32610.00 | 8 |
| 2006 | 4 | 19357.00 | 13 |
| 2006 | 5 | 1789.00 | 4 |
| 2006 | 6 | 8307.00 | 8 |

**Answer:** Revenue is volatile; March 2006 is the peak month ($32,610), followed by a drop in May ($1,789) and partial recovery in June ($8,307).

**Q: Which products drive the most revenue?**

| PRODUCT_NAME | PRODUCT_CATEGORY | NET_SALES | UNITS |
|---|---|---:|---:|
| Northwind Traders Coffee | Beverages | 29900.00 | 650 |
| Northwind Traders Beer | Beverages | 6818.50 | 487 |
| Northwind Traders Marmalade | Jams, Preserves | 3240.00 | 40 |
| Northwind Traders Mozzarella | Dairy (source category value issue) | 3132.00 | 90 |
| Northwind Traders Clam Chowder | Soups | 2799.90 | 290 |

**Answer:** Coffee is the clear revenue driver ($29.9k). Beverages dominate top sales; one category value shows a source data-quality issue (raw table name leaked into category), which should be cleaned in staging.

**Q: Who are the best customers?**

| CUSTOMER_COMPANY | CUSTOMER_COUNTRY | NET_SALES | ORDERS |
|---|---|---:|---:|
| Company BB | USA | 15433.00 | 3 |
| Company G | USA | 13800.00 | 1 |
| Company F | USA | 8007.50 | 5 |
| Company D | USA | 4949.00 | 4 |
| Company H | USA | 4683.00 | 5 |

**Answer:** Company BB is the top customer by net sales ($15.4k). Top customers are concentrated in the USA in this dataset.

### Product Inventory

**Q: Which products need reorder now (latest snapshot)?**

| PRODUCT_NAME | PRODUCT_CATEGORY | UNITS_IN_STOCK | REORDER_LEVEL | LIST_PRICE |
|---|---|---:|---:|---:|
| Northwind Traders Vegetable Soup | Soups | 0 | 100 | 2 |
| Northwind Traders Chicken Soup | Soups | 0 | 100 | 2 |
| Northwind Traders Hot Cereal | Cereal | 0 | 50 | 5 |
| Northwind Traders Crab Meat | Canned Meat | 0 | 30 | 18 |
| Northwind Traders Smoked Salmon | Canned Meat | 0 | 30 | 4 |

**Answer:** Multiple SKUs are at zero stock and below reorder level (including soups/canned goods/cereal). Crab Meat has the highest list price among the shown risks, so it should be prioritized for reorder review.

## Dashboard

The Streamlit dashboard (`dashboard/app.py`) uses the **REPORTER** role and reads only `ANALYTICS_DB.MARTS` OBTs.

### Sales Overview Page
![Sales Dashboard](readme%20images/sales%20dashborad.png)

### Product Inventory Page
![Product Inventory Dashboard](readme%20images/product%20dashboard.png)

## Airflow + dbt Docs (Screenshots)

The repo includes dashboard/architecture images in `readme images/`. Add orchestration and dbt-doc screenshots after running locally (recommended filenames):

- `readme images/airflow_dags.png` — Airflow DAGs view (ingestion + transform)
- `readme images/airflow_asset_lineage.png` — Asset/DAG dependency showing `RAW_LOADED`
- `readme images/dbt_docs_lineage.png` — dbt docs lineage graph
- `readme images/dbt_docs_model.png` — dbt docs model/column page

Generate dbt docs locally:

```bash
cd dbt_modeling
dbt docs generate
dbt docs serve
```

Run Airflow locally (Astronomer):

```bash
cd airflow
astro dev start
# open http://localhost:8080
```

## Setup Instructions (Reproducible)

### Prerequisites

- Docker Desktop / Docker Compose
- Python 3.10+
- Snowflake account
- AWS S3 bucket + credentials
- (Optional) Astronomer CLI / Airflow runtime

### 1. Clone and configure environment

```bash
git clone <your-repo-url>
cd "northwind project"
cp .env.example .env
```

Fill `.env` with your MySQL, AWS, and Snowflake values. **Do not commit secrets**.

### 2. Start MySQL source

```bash
docker compose up -d
```

Adminer: `http://localhost:8081` (server `mysql`, user/password `northwind`, db `northwind`).

### 3. Create Snowflake infrastructure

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

### 6. Configure dbt profile and run transformations

Create/update `~/.dbt/profiles.yml` (profile name: `dbt_modeling`) with `dev` and `prod` targets. Example:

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
# or for marts path only (builds upstream dependencies)
dbt run --select +path:models/marts --exclude package:dbt_project_evaluator
dbt test
```

### 7. Run Airflow (optional/local orchestration)

```bash
cd airflow
astro dev start
```

Airflow UI: `http://localhost:8080`

### 8. Run the dashboard

Set dashboard env vars (or `.env`) for Snowflake REPORTER:

```env
SNOWFLAKE_ACCOUNT=<account>
SNOWFLAKE_USER=REPORTER_USER
SNOWFLAKE_PRIVATE_KEY_PATH=./snowflake_keys/reporter_rsa_key.p8
SNOWFLAKE_WAREHOUSE=TRANSFORM_WH
SNOWFLAKE_SCHEMA=MARTS
```

Run:

```bash
cd "northwind project"
.\dbt-env\Scripts\streamlit.exe run dashboard/app.py
```

## RBAC (Proof of Least Privilege)

Snowflake roles are defined in `infra/snowflake/03_roles_rbac.sql`:

- `LOADER`: write access to `RAW_DB`
- `TRANSFORMER`: read RAW, write `ANALYTICS_DB`/`DEV_DB`
- `REPORTER`: read-only access to `ANALYTICS_DB.MARTS` only

The dashboard connects as `REPORTER` and includes a live RBAC check button that attempts a blocked query against `RAW_DB.NORTHWIND.ORDERS`.

## Project Structure

```text
northwind project/
├── airflow/                 # Airflow DAGs (ingestion/transform, local Docker Compose)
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

- **Schema naming matters in dbt + Snowflake:** running with the wrong target/schema can build valid objects in the "wrong" place; fully qualified refs and clear `dev`/`prod` profiles prevent confusion.
- **Future grants are not retroactive:** `REPORTER` could not see newly built OBT views until `GRANT SELECT ON ALL VIEWS ...` was applied (future grants only apply to objects created after grant creation).
- **Data-aware orchestration beats cron offsets:** using Airflow Assets (`RAW_LOADED`) removes fragile "ingestion at 2:00, transform at 2:30" timing assumptions.
- **RBAC should be demonstrated, not just documented:** a live "blocked query" check in the dashboard proves least privilege.
- **BI tools are sensitive to data types:** Snowflake `Decimal` values caused Python/Plotly issues until numeric columns were normalized.
- **Warehouse context is operationally important:** Snowflake sessions can fail with `No active warehouse selected`; the dashboard now sets/ensures warehouse explicitly.
- **Data quality shows up at the mart layer:** the top-products query exposed a dirty category value (`Dairy \`dl_northwind\`.\`products\``), proving why staging cleanup and tests matter.

## Documentation

- [Architecture](docs/architecture.md)
- [Data Dictionary](docs/data_dictionary.md)
- [Cost Analysis](docs/cost_analysis.md)

## Status

- [x] MySQL source + seed data
- [x] dlt ingestion pipeline (MySQL -> S3)
- [x] Snowflake infra + RBAC
- [x] dbt staging/marts/OBTs
- [x] Airflow DAG wiring (data-aware via Assets)
- [x] Streamlit dashboard (Sales + Inventory, REPORTER role)
- [x] README with real query results and screenshots
- [ ] Add Airflow/dbt docs screenshots to `readme images/`
- [ ] Expand CI/CD and Terraform coverage
