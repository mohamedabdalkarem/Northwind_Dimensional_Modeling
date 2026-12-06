# Airflow (local)

- Runs on Airflow 2.10.5 via `docker compose up` in this folder.
- Connections expected: `snowflake_default`, `aws_default`, `mysql_default`.
- DAGs:
  - `northwind_ingestion`: MySQL -> S3 -> Snowflake RAW, then emits `RAW_LOADED` dataset.
  - `northwind_transform`: triggered by `RAW_LOADED`, runs dbt build via BashOperator .

## Run

```bash
docker compose up -d --build
```

Airflow UI: http://localhost:8080 (admin/admin)
