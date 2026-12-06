"""Ingestion DAG: dlt extract (MySQL->S3) -> COPY INTO Snowflake -> reconcile.

Every task is idempotent: extract replaces landed files (dlt full-refresh),
copy_into truncates RAW before loading, and reconcile is a read-only count check.
On success the RAW_LOADED Asset is emitted so the transform DAG can react.

Retry philosophy:
  * Transient infrastructure errors (network blips, Snowflake/S3/MySQL timeouts)
    retry: default_args retries=2 with exponential backoff.
  * Data-quality failures (row-count mismatch in reconcile) must NOT retry —
    retrying a bad count just re-serves stale/wrong data. reconcile therefore
    runs with retries=0 so it fails fast and alerts.
"""
from airflow.datasets import Dataset
from airflow.decorators import dag, task
from airflow.providers.mysql.hooks.mysql import MySqlHook
from airflow.providers.snowflake.hooks.snowflake import SnowflakeHook
try:
    from include.callbacks import slack_failure_callback
except Exception:
    def slack_failure_callback(context):
        print(f"Task failed: {context.get('task_instance')}")
import pendulum

try:
    from airflow.providers.snowflake.operators.snowflake import SnowflakeOperator as _SnowflakeOperator

    def _make_sql_operator(*, task_id: str, sql, snowflake_conn_id: str):
        return _SnowflakeOperator(task_id=task_id, snowflake_conn_id=snowflake_conn_id, sql=sql)
except Exception:
    from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator as _SQLExecuteQueryOperator

    def _make_sql_operator(*, task_id: str, sql, snowflake_conn_id: str):
        return _SQLExecuteQueryOperator(task_id=task_id, conn_id=snowflake_conn_id, sql=sql)

try:
    from ingestion.northwind_source import TABLE_NAMES
except Exception:
    # Keep DAG importable even when ingestion package isn't mounted in Airflow.
    TABLE_NAMES = [
        "orders_status", "orders_tax_status", "order_details_status", "purchase_order_status",
        "inventory_transaction_types", "privileges", "customers", "suppliers", "employees",
        "shippers", "employee_privileges", "products", "orders", "invoices", "order_details",
        "purchase_orders", "purchase_order_details", "inventory_transactions",
    ]

RAW_LOADED = Dataset("snowflake://RAW_DB/NORTHWIND")
RAW_SCHEMA = "RAW_DB.NORTHWIND"

TABLE_LOAD_SQL = []
for table in TABLE_NAMES:
    TABLE_LOAD_SQL.append(f"TRUNCATE TABLE IF EXISTS {RAW_SCHEMA}.{table};")
    TABLE_LOAD_SQL.append(
        f"""COPY INTO {RAW_SCHEMA}.{table} (raw_data, _source_file, _load_id)
  FROM (SELECT $1, METADATA$FILENAME, $1:_dlt_load_id::VARCHAR
        FROM @{RAW_SCHEMA}.s3_raw_stage/{table}/)
  PATTERN = '.*load_date=.*[.]parquet' ON_ERROR = ABORT_STATEMENT;"""
    )

DEFAULT_ARGS = {
    "owner": "northwind",
    "retries": 2,
    "retry_delay": pendulum.duration(seconds=30),
    "retry_exponential_backoff": True,
    "execution_timeout": pendulum.duration(hours=1),
    "on_failure_callback": slack_failure_callback,
}

@dag(
    schedule="@daily",
    start_date=pendulum.datetime(2024, 1, 1),
    catchup=False,
    default_args=DEFAULT_ARGS,
    max_active_runs=1,
    tags=["northwind", "ingestion"],
)
def northwind_ingestion():

    @task(retries=2)
    def extract():
        """dlt extract: MySQL -> S3 (Parquet). Idempotent via full-refresh.

        Retries on transient network errors only.
        """
        from ingestion.pipeline import run_extract  # Task 10-11

        load_info = run_extract(full_refresh=True)
        print(load_info)
        return load_info

    copy_into = _make_sql_operator(
        task_id="copy_into",
        snowflake_conn_id="snowflake_default",
        sql=TABLE_LOAD_SQL,
    )

    @task(outlets=[RAW_LOADED], retries=0)
    def reconcile(load_info=None):
        """Row-count check: MySQL source vs Snowflake RAW. Read-only (idempotent).

        retries=0: this is a data-quality gate. A mismatch means something is
        wrong upstream; retrying would just re-serve the same bad comparison.
        Fails fast so Slack alerting fires once, not on every retry.
        """
        mysql_hook = MySqlHook(mysql_conn_id="mysql_default")
        snowflake_hook = SnowflakeHook(snowflake_conn_id="snowflake_default")

        mismatches = []
        for table in TABLE_NAMES:
            mysql_count = mysql_hook.get_first(f"SELECT COUNT(*) FROM {table}")[0]
            sf_count = snowflake_hook.get_first(
                f"SELECT COUNT(*) FROM {RAW_SCHEMA}.{table}"
            )[0]
            if mysql_count != sf_count:
                mismatches.append(
                    f"{table}: mysql={mysql_count} snowflake={sf_count}"
                )

        if mismatches:
            raise ValueError("Row-count mismatch:\n  " + "\n  ".join(mismatches))

    extract() >> copy_into >> reconcile()


northwind_ingestion()
