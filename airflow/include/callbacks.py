"""Airflow failure callbacks."""
from __future__ import annotations

import json
import os
from urllib import request


def slack_failure_callback(context):
    """Post a minimal failure alert to Slack if SLACK_WEBHOOK_URL is configured."""
    webhook = os.getenv("SLACK_WEBHOOK_URL")
    dag_id = getattr(context.get("dag"), "dag_id", "unknown_dag")
    task_id = getattr(context.get("task_instance"), "task_id", "unknown_task")
    run_id = context.get("run_id", "unknown_run")
    logical_date = context.get("logical_date") or context.get("execution_date")
    log_url = getattr(context.get("task_instance"), "log_url", "")
    message = (
        f":x: Airflow task failed\n"
        f"*DAG:* `{dag_id}`\n"
        f"*Task:* `{task_id}`\n"
        f"*Run:* `{run_id}`\n"
        f"*When:* `{logical_date}`\n"
        f"*Log:* {log_url}"
    )

    if not webhook:
        print(message)
        return

    payload = json.dumps({"text": message}).encode("utf-8")
    req = request.Request(webhook, data=payload, headers={"Content-Type": "application/json"})
    try:
        with request.urlopen(req, timeout=10) as resp:
            resp.read()
    except Exception as e:
        print(f"Slack alert failed: {e}\n{message}")
