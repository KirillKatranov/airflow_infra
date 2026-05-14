"""
Минимальный DAG для проверки, что события доходят до Sentry.

Sentry инициализирует сам Airflow (`airflow.cfg` → `[sentry]` или `SENTRY_DSN`).
В DAG не вызываем `sentry_sdk.init()`.
"""
from __future__ import annotations

import logging
from datetime import datetime

import sentry_sdk
from airflow.sdk import DAG, task

logger = logging.getLogger(__name__)

DAG_ID = "sentry_message_smoke"


def _sentry_ready() -> bool:
    try:
        return sentry_sdk.Hub.current.client is not None
    except Exception:
        return False


with DAG(
    dag_id=DAG_ID,
    schedule=None,
    start_date=datetime(2026, 5, 1),
    catchup=False,
    tags=["sentry", "smoke"],
    default_args={"retries": 0},
):

    @task(task_id="send_test_message")
    def send_test_message() -> str:
        if not _sentry_ready():
            logger.warning(
                "Sentry не активен в процессе воркера — проверьте [sentry] и перезапуск воркеров"
            )
            return "skipped"

        sentry_sdk.capture_message(
            "Smoke test: тестовое сообщение из Airflow",
            level="info",
        )
        # try:
        #     sentry_sdk.flush(timeout=5.0)
        # except Exception:
        #     logger.debug("sentry flush failed", exc_info=True)
        return "sent"

    send_test_message()
