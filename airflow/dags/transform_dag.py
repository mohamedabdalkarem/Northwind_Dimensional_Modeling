"""Transform DAG: run dbt after RAW_LOADED is emitted by ingestion.

Uses plain Airflow BashOperator . Runs dbt in the dedicated dbt venv.
"""
from airflow.datasets import Dataset
from airflow.decorators import dag
from airflow.models import Variable
from airflow.operators.bash import BashOperator
try:
    from include.callbacks import slack_failure_callback
except Exception:
    def slack_failure_callback(context):
        print(f"Task failed: {context.get('task_instance')}")
import pendulum

RAW_LOADED = Dataset("snowflake://RAW_DB/NORTHWIND")

DEFAULT_ARGS = {
    "owner": "northwind",
    "retries": 2,
    "retry_delay": pendulum.duration(seconds=30),
    "retry_exponential_backoff": True,
    "execution_timeout": pendulum.duration(hours=2),
    "on_failure_callback": slack_failure_callback,
}


@dag(
    schedule=[RAW_LOADED],
    start_date=pendulum.datetime(2024, 1, 1),
    catchup=False,
    default_args=DEFAULT_ARGS,
    max_active_runs=1,
    dag_id="northwind_transform",
    tags=["northwind", "transform"],
)
def northwind_transform():
    dbt_dir = Variable.get("northwind_dbt_dir", default_var="/opt/airflow/include/dbt")
    dbt_target = Variable.get("northwind_dbt_target", default_var="dev")
    dbt_bin = Variable.get("northwind_dbt_bin", default_var="/home/airflow/dbt_venv/bin/dbt")
    dbt_profiles_dir = Variable.get("northwind_dbt_profiles_dir", default_var="/opt/airflow/include/dbt")

    dbt_env = "export DBT_PROFILES_DIR='{{ params.profiles_dir }}'; "
    dbt_cmd = (
        "set -euo pipefail; "
        + dbt_env
        + "cd '{{ params.dbt_dir }}'; "
        + "'{{ params.dbt_bin }}' deps --target {{ params.target }}; "
        + "'{{ params.dbt_bin }}' build --select +path:models/marts --exclude package:dbt_project_evaluator --target {{ params.target }}"
    )

    BashOperator(
        task_id="dbt_build_marts",
        bash_command=dbt_cmd,
        params={
            "dbt_dir": dbt_dir,
            "dbt_bin": dbt_bin,
            "target": dbt_target,
            "profiles_dir": dbt_profiles_dir,
        },
    )


northwind_transform()
