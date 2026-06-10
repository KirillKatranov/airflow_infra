from __future__ import annotations
from datetime import datetime

from airflow.sdk import DAG, task, task_group

with DAG(dag_id="check_plan_interval", schedule="15 11 * * 1,3,4,6", start_date=datetime(2026, 5, 7, 11, 0), catchup=False):

    @task
    def check1_func():
        return 1

    check1_func()