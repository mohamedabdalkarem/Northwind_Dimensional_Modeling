# Architecture

The Northwind Analytics Engineering Pipeline is an end-to-end ELT system that turns a
transactional MySQL database into governed, analytics-ready Snowflake models and a
business-facing Streamlit dashboard. The design separates ingestion, storage,
transformation, orchestration, and consumption so that each layer has one clear
responsibility and can be tested independently.

## 1. System Context

```mermaid
flowchart LR
    subgraph Source["Source system"]
        MySQL[("MySQL 8<br/>Northwind OLTP")]
    end

    subgraph Ingestion["Ingestion"]
        DLT["dlt (Python)<br/>extract + load"]
    end

    subgraph Landing["Landing zone"]
        S3[("Amazon S3<br/>Parquet files")]
    end

    subgraph Warehouse["Snowflake"]
        RAW[("RAW_DB.NORTHWIND<br/>VARIANT rows")]
        STG["ANALYTICS_DB.STAGING<br/>dbt staging views"]
        MARTS[("ANALYTICS_DB.MARTS<br/>dimensions, facts, OBTs")]
        SNAP[("ANALYTICS_DB.SNAPSHOTS<br/>SCD Type 2 history")]
    end

    subgraph Orchestration["Orchestration"]
        AF["Apache Airflow<br/>ingestion + transform DAGs"]
    end

    subgraph Consumption["Consumption"]
        BI["Streamlit + Plotly<br/>REPORTER role"]
    end

    MySQL --> DLT
    DLT --> S3
    S3 -->|"COPY INTO"| RAW
    RAW --> STG
    STG --> MARTS
    STG --> SNAP
    AF -.->|"triggers extract"| DLT
    AF -.->|"truncate + load"| RAW
    AF -.->|"dbt build"| MARTS
    BI -->|"SELECT"| MARTS
```

## 2. Component Inventory

| Component | Location | Responsibility |
|---|---|---|
| Source database | `docker-compose.yml`, `mysql/` | Runs MySQL 8 with the Northwind schema and seed data. Adminer is exposed for local browsing. |
| Ingestion pipeline | `ingestion/pipeline.py`, `ingestion/northwind_source/` | Extracts every Northwind table with dlt and lands Parquet files in S3. |
| Landing zone | Amazon S3 | Durable, replayable Parquet layer partitioned by table and load date. |
| Raw warehouse layer | `infra/snowflake/05_raw_tables_copy.sql` | One `RAW_DB.NORTHWIND` table per source table, storing each row as `VARIANT`. |
| Transformation project | `dbt_modeling/` | Builds staging views, dimensions, facts, OBTs, snapshots, and data-quality tests. |
| Orchestration | `airflow/dags/` | Runs ingestion and transformation, connects them through the `RAW_LOADED` Airflow Asset, retries transient failures, and sends failure callbacks. |
| Access control | `infra/snowflake/03_roles_rbac.sql` | Creates `LOADER`, `TRANSFORMER`, and `REPORTER` roles plus one key-pair service user per role. |
| Cost controls | `infra/snowflake/02_warehouses.sql`, `infra/snowflake/06_resource_monitor.sql` | XSMALL warehouses with 60-second auto-suspend and a shared monthly credit monitor. |
| Reporting layer | `dashboard/app.py` | Streamlit application that reads only `ANALYTICS_DB.MARTS` through the `REPORTER` role. |

## 3. End-to-End Data Flow

1. **Source extraction.** dlt reads all Northwind tables from MySQL. The Airflow
   ingestion task runs a full refresh so that the landed files always represent the
   current source state.
2. **Landing.** dlt writes Parquet files to:
   `s3://<bucket>/raw/<table>/load_date=YYYY-MM-DD/<run_id>.parquet`.
3. **Raw load.** The ingestion DAG truncates each `RAW_DB.NORTHWIND` table and runs
   `COPY INTO` from the external stage. Raw tables keep the full source row in a
   `VARIANT` column, so source schema changes do not break the load.
4. **Reconciliation.** The DAG compares MySQL and Snowflake row counts for every
   table. A mismatch fails the run and triggers the failure callback instead of
   publishing the `RAW_LOADED` Asset.
5. **Transformation.** The transform DAG is triggered by the `RAW_LOADED` Asset. dbt
   builds staging views and downstream dimensions, facts, and OBTs.
6. **Consumption.** Streamlit connects with the `REPORTER` role and queries the OBT
   views in `ANALYTICS_DB.MARTS`.

```mermaid
sequenceDiagram
    autonumber
    participant AF as Airflow
    participant MY as MySQL
    participant DLT as dlt
    participant S3 as Amazon S3
    participant SF as Snowflake
    participant DBT as dbt
    participant BI as Streamlit

    AF->>MY: Read source tables
    MY-->>DLT: Source rows
    DLT->>S3: Write Parquet snapshots
    AF->>SF: TRUNCATE RAW tables
    AF->>SF: COPY INTO from S3 stage
    AF->>SF: Compare source and RAW row counts
    AF-->>AF: Emit RAW_LOADED Asset
    AF->>DBT: dbt build marts
    DBT->>SF: Create staging views, dimensions, facts, OBTs
    BI->>SF: Query MARTS as REPORTER
```

## 4. Data Layers

| Layer | Snowflake location | Materialization | Refresh behavior | Purpose |
|---|---|---|---|---|
| Raw | `RAW_DB.NORTHWIND` | Tables | Truncated and reloaded by the ingestion DAG | Schema-on-read landing of source rows as `VARIANT`. |
| Staging | `ANALYTICS_DB.STAGING` | Views | Rebuilt when referenced | Typed, renamed, trimmed, and standardized source data. |
| Dimensions | `ANALYTICS_DB.MARTS` | Tables | Rebuilt each dbt run | Conformed descriptive entities with surrogate keys and unknown members. |
| Facts | `ANALYTICS_DB.MARTS` | Incremental tables (sales, lifecycle); table (inventory) | Merged on natural keys or fully rebuilt | Business-process measurements at a declared grain. |
| OBTs | `ANALYTICS_DB.MARTS` | Views | Rebuilt when referenced | Flat, dashboard-ready joins of facts and dimensions. |
| Snapshots | `ANALYTICS_DB.SNAPSHOTS` | dbt snapshots | Updated each dbt run | Type 2 history for customers and products. |

### Storage layout

```text
s3://<bucket>/raw/
├── customers/load_date=YYYY-MM-DD/<run_id>.parquet
├── employees/load_date=YYYY-MM-DD/<run_id>.parquet
├── order_details/load_date=YYYY-MM-DD/<run_id>.parquet
├── orders/load_date=YYYY-MM-DD/<run_id>.parquet
└── ...
```

Each raw table has four columns:

| Column | Type | Meaning |
|---|---|---|
| `raw_data` | `VARIANT` | The complete source row as written by dlt. |
| `_loaded_at` | `TIMESTAMP_LTZ` | Snowflake-side load timestamp. |
| `_source_file` | `VARCHAR` | Staged file that produced the row. |
| `_load_id` | `VARCHAR` | dlt load identifier for the run. |

## 5. Orchestration

| DAG | Schedule | Tasks | Notes |
|---|---|---|---|
| `northwind_ingestion` | `@daily` | `extract` → `copy_into` → `reconcile` | `reconcile` publishes the `RAW_LOADED` Asset. Transient tasks retry twice with exponential backoff; `reconcile` has `retries=0` because a data-quality failure should fail fast. |
| `northwind_transform` | `[RAW_LOADED]` | `dbt_build_marts` | Runs `dbt deps` and `dbt build --select +path:models/marts --exclude package:dbt_project_evaluator`. Triggered by the Asset rather than a fixed clock offset. |

Both DAGs use `max_active_runs=1`, an execution timeout, and the shared
`slack_failure_callback` in `airflow/include/callbacks.py`. The callback logs by
default and sends a Slack message when `SLACK_WEBHOOK_URL` is configured.

An optional event-driven path is documented in `infra/snowflake/07_snowpipe.sql`.
It creates one Snowpipe per raw table so S3 object-created events can load files
without waiting for the Airflow COPY step.

## 6. Security Model

Snowflake access is separated by responsibility. Each role has a dedicated
`TYPE = SERVICE` user and authenticates with an RSA key pair instead of a password.

| Role | Warehouse | Read | Write |
|---|---|---|---|
| `LOADER` | `LOADING_WH` | `RAW_DB.NORTHWIND` | `RAW_DB.NORTHWIND` tables, stages, file formats, pipes |
| `TRANSFORMER` | `TRANSFORM_WH` | `RAW_DB.NORTHWIND` | `ANALYTICS_DB.STAGING`, `ANALYTICS_DB.MARTS`, `ANALYTICS_DB.SNAPSHOTS`, `DEV_DB` |
| `REPORTER` | `TRANSFORM_WH` | `ANALYTICS_DB.MARTS` | None |

`REPORTER` receives no schema-level usage grant on `RAW_DB.NORTHWIND` or on
`ANALYTICS_DB.STAGING`/`SNAPSHOTS`, so the least-privilege boundary is enforced by
omission. The dashboard also includes an RBAC proof panel that attempts to read
`RAW_DB.NORTHWIND.ORDERS` and surfaces the expected permission error.

AWS access uses a Snowflake storage integration with an IAM trust relationship;
long-lived AWS keys are not embedded in the stage definition.

## 7. Reliability and Data Quality

| Control | Implementation |
|---|---|
| Source freshness | `source.yml` warns after 12 hours and errors after 24 hours without a fresh `_loaded_at`. |
| Staging tests | Uniqueness, not-null, accepted-values, relationship, and range tests. Most staging checks are `severity: warn` so they surface issues without blocking the pipeline. |
| Model contracts | Mart models enforce column names and data types with `contract.enforced: true`. |
| Fact reconciliation | `tests/revenue_reconciliation.sql` compares staging net revenue to fact net revenue within 0.01. |
| Orphan detection | `tests/orphan_facts.sql` fails when more than 50 fact rows reference the unknown dimension member. |
| Recency checks | `dbt_expectations` checks that facts contain data from the last 7 days. |
| Grain checks | Fact and OBT models test unique keys or unique column combinations. |
| Ingestion reconciliation | The ingestion DAG compares source and RAW row counts for every table before publishing the Asset. |
| Cost guardrail | `PIPELINE_CREDIT_MONITOR` notifies at 75% and suspends at 100% of the monthly credit quota. |

## 8. Operational Commands

```bash
# Start the local source database and Adminer
docker compose up -d

# Run ingestion directly (appends a new dated snapshot per run)
python -m ingestion.pipeline

# Replace previously landed files instead of appending
python -m ingestion.pipeline --full-refresh

# Build and test the dbt project
cd dbt_modeling
dbt deps
dbt build --exclude package:dbt_project_evaluator

# Generate and serve the dbt documentation site
dbt docs generate
dbt docs serve

# Start Airflow
cd airflow
docker compose up -d --build

# Start the dashboard
streamlit run dashboard/app.py
```

## 9. Design Decisions

- **ELT instead of ETL.** Raw source rows land unchanged in Snowflake. Business
  logic, typing, and naming live in version-controlled dbt models, which keeps the
  pipeline replayable and the transformations reviewable.
- **Schema-on-read raw layer.** Storing each row in `VARIANT` means a new or changed
  source column does not require a raw-table migration; staging explicitly projects
  the columns it needs.
- **Parquet on S3.** The landing zone is columnar, compressed, and independent of
  Snowflake compute, so raw data can be replayed or audited.
- **Airflow Assets instead of cron offsets.** The transform DAG runs when data is
  actually ready, which removes the fragile timing dependency between ingestion and
  transformation.
- **Dimensional modeling in dbt.** Staging isolates source cleanup; dimensions,
  facts, and OBTs expose stable business concepts. Facts state their grain and use
  surrogate keys with unknown members for resilient joins.
- **Separate warehouses and roles.** Loading and transformation have separate compute
  and permissions, and reporting is read-only against the marts layer.

## 10. Known Limitations

- Ingestion runs a full refresh; there is no per-table incremental cursor yet. Most
  source tables expose `modified_at`, and `inventory_transactions` exposes
  `transaction_modified_date`, so incremental loading is a feasible next step.
- Dashboard queries are not currently tagged in `QUERY_HISTORY`, so their credit
  consumption is not attributed to a named workload. See `cost_analysis.md` for the
  recommended tagging change.
- The OBTs are views. They are cheap to build but push join cost into every dashboard
  query; materializing them would trade storage for faster and more predictable BI
  queries.
- The `scd_integrity` test assumes Type 2 `valid_from`/`valid_to` columns on
  `dim_customer`. The current dimensions are Type 1, while Type 2 history is kept in
  the `SNAPSHOTS` schema.
- The Terraform configuration in `infra/terraform/` is a placeholder; the manual SQL
  scripts in `infra/snowflake/` are the source of truth.

## Related Documentation

- [Data Dictionary](data_dictionary.md)
- [Cost Analysis](cost_analysis.md)
- [Project README](../README.md)
