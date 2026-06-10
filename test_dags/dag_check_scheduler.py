from __future__ import annotations
from datetime import datetime

from airflow.sdk import DAG, task, task_group

with DAG(dag_id="check_scheduler", schedule="15 11 * * *", start_date=datetime(2026, 5, 8, 11, 15), catchup=False):

    @task
    def check1_func():
        return 1

    check1_func()