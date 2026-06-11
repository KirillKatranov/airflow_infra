"""
DAG: ozon_stocks
Парсит POST /v4/product/info/stocks Ozon для каждого кабинета (Airflow
Variable "ozon_accounts") × набора параметров (PARAM_SETS).
Данные сохраняются в MinIO/S3 по схеме Hive-партиционирования:

  raw/
    marketplace=ozon/
      entity=stocks/
        api_version=v4/
          schema_version=<SCHEMA_VERSION>/
            params=<param_set_name>/
              seller_id=<legal_entity>/
                date=<date>/
                  run_id=<run_id>/
                    part-000001.json.gz
                    _metadata.json
                    _SUCCESS

Для отправки ошибок в Sentry (sentry.io): задайте SENTRY_DSN
  (Project → Settings → Client Keys). Опционально: SENTRY_ENVIRONMENT, SENTRY_RELEASE.

Таски обёрнуты в ``sentry_utils.sentry_capture_task_errors`` под ``@task``, чтобы
исключения, «вырвавшиеся» из callable, гарантированно уходили в Sentry (flush + re-raise).
"""

from __future__ import annotations

import logging
from datetime import datetime, timedelta
from typing import Any

import ozon_common
import raw_storage
import sentry_sdk
from airflow.sdk import DAG, Variable, task
from botocore.exceptions import ClientError
from sentry_utils import sentry_capture_task_errors, sentry_task_scope

logger = logging.getLogger(__name__)

DAG_ID = "ozon_stocks"

ENTITY = "stocks"
API_VERSION = "v4"
SCHEMA_VERSION = "2026-06-10"
OZON_STOCKS_URL = f"{ozon_common.OZON_BASE_URL}/v4/product/info/stocks"
PAGE_LIMIT = 1000

# Наборы параметров для эндпоинта stocks. Сейчас один — соответствует
# текущему files/stocks,py (filter.visibility=ALL). Новые наборы (например,
# другие visibility) добавляются сюда же и автоматически попадут в
# cross-product по аккаунтам через .expand(account=..., param_set=PARAM_SETS).
PARAM_SETS: list[dict[str, Any]] = [
    {"name": "all", "filter": {"visibility": "ALL"}},
]


def _fetch_stocks(client_id: str, api_key: str, filter_params: dict) -> list[dict]:
    return ozon_common.paginate_cursor(
        OZON_STOCKS_URL,
        headers=ozon_common.ozon_headers(client_id, api_key),
        base_payload={"filter": filter_params},
        limit=PAGE_LIMIT,
    )


with DAG(
    dag_id=DAG_ID,
    description="Парсинг /v4/product/info/stocks Ozon → S3 (MinIO)",
    start_date=datetime(2026, 6, 10),
    schedule="0 4 * * *",
    catchup=False,
    default_args={
        "retries": 3,
        "retry_delay": timedelta(minutes=5),
        "retry_exponential_backoff": True,
    },
    tags=["ozon", "stocks", "raw"],
) as dag:

    @task
    @sentry_capture_task_errors
    def get_ozon_accounts() -> list[dict]:
        """Возвращает список кабинетов Ozon из Airflow Variable "ozon_accounts"."""
        with sentry_task_scope(DAG_ID, "get_ozon_accounts"):
            accounts = Variable.get(ozon_common.ACCOUNTS_VARIABLE, deserialize_json=True)
            logger.info("Loaded %d Ozon accounts", len(accounts))
            return accounts

    @task
    @sentry_capture_task_errors
    def fetch_and_save(account: dict, param_set: dict, **context) -> str:
        """
        Динамическая таска на каждую пару (кабинет, набор параметров):
          1. Загружает остатки через POST /v4/product/info/stocks (курсорная пагинация).
          2. Сохраняет в S3:
               part-000001.json.gz — данные
               _metadata.json      — метаинформация прогона
               _SUCCESS            — маркер успешного завершения
        """
        legal_entity: str = account["legal_entity"]
        client_id: str = account["client_id"]
        api_key: str = account["api_key"]
        param_name: str = param_set["name"]
        filter_params: dict = param_set["filter"]

        with sentry_task_scope(
            DAG_ID, "fetch_and_save", seller_id=legal_entity, param_set=param_name
        ):
            data_interval_start = context.get("data_interval_start") or datetime.utcnow()
            date_str = data_interval_start.strftime("%Y-%m-%d")
            run_id: str = context.get("run_id", f"manual__{date_str}")
            ti = context.get("ti")
            map_index = context.get("map_index")
            if map_index is None and ti is not None:
                map_index = getattr(ti, "map_index", None)

            sentry_sdk.set_context(
                "ozon_stocks_run",
                {
                    "legal_entity": legal_entity,
                    "client_id": client_id,
                    "param_set": param_name,
                    "date": date_str,
                    "run_id": run_id,
                    "map_index": map_index,
                    "s3_bucket": raw_storage.S3_BUCKET,
                    "s3_endpoint_url": raw_storage.S3_ENDPOINT_URL,
                },
            )

            logger.info("Processing seller_id=%s | params=%s", legal_entity, param_name)

            items = _fetch_stocks(client_id, api_key, filter_params)
            logger.info(
                "seller_id=%s | params=%s: fetched %d items",
                legal_entity,
                param_name,
                len(items),
            )

            try:
                s3 = raw_storage.s3_client()
                raw_storage.ensure_bucket(s3)

                prefix = raw_storage.build_prefix(
                    marketplace=ozon_common.MARKETPLACE,
                    entity=ENTITY,
                    api_version=API_VERSION,
                    schema_version=SCHEMA_VERSION,
                    seller_id=legal_entity,
                    date_str=date_str,
                    run_id=run_id,
                    extra_parts={"params": param_name},
                )

                raw_storage.put_gzip_json(s3, f"{prefix}/part-000001.json.gz", items)
                raw_storage.put_json(
                    s3,
                    f"{prefix}/_metadata.json",
                    {
                        "marketplace": ozon_common.MARKETPLACE,
                        "entity": ENTITY,
                        "api_version": API_VERSION,
                        "schema_version": SCHEMA_VERSION,
                        "param_set": param_name,
                        "filter": filter_params,
                        "seller_id": legal_entity,
                        "client_id": client_id,
                        "date": date_str,
                        "run_id": run_id,
                        "item_count": len(items),
                        "created_at": datetime.utcnow().isoformat() + "Z",
                    },
                )
                raw_storage.put_success(s3, f"{prefix}/_SUCCESS")
            except ClientError as exc:
                err = (exc.response or {}).get("Error") or {}
                sentry_sdk.set_context(
                    "s3_client",
                    {
                        "bucket": raw_storage.S3_BUCKET,
                        "error_code": err.get("Code"),
                        "error_message": err.get("Message"),
                    },
                )
                raise

            s3_path = f"s3://{raw_storage.S3_BUCKET}/{prefix}/"
            logger.info("seller_id=%s | params=%s: saved to %s", legal_entity, param_name, s3_path)
            return s3_path

    accounts = get_ozon_accounts()
    fetch_and_save.expand(account=accounts, param_set=PARAM_SETS)


if __name__ == "__main__":
    dag.test()
