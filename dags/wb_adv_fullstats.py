"""
DAG: wb_adv_fullstats
Парсит /adv/v3/fullstats Wildberries для каждого активного API-ключа.
Данные сохраняются в MinIO/S3 по схеме Hive-партиционирования:

  raw/
    marketplace=wildberries/
      entity=adv_fullstats/
        api_version=v3/
          schema_version=<SCHEMA_VERSION>/
            seller_id=<legal_entity>/
              date=<date>/
                run_id=<run_id>/
                  part-000001.json.gz
                  _metadata.json
                  _SUCCESS
"""

from __future__ import annotations

import gzip
import json
import logging
import os
import time
from datetime import datetime, timedelta
from io import BytesIO

import boto3
import requests
from airflow.sdk import DAG, task
from airflow.providers.postgres.hooks.postgres import PostgresHook
from botocore.client import Config
from botocore.exceptions import ClientError
from sqlalchemy import text

logger = logging.getLogger(__name__)

# ─── Static config ─────────────────────────────────────────────────────────────

MARKETPLACE = "wildberries"
ENTITY = "adv_fullstats"
API_VERSION = "v3"
SCHEMA_VERSION = "2026-04-24"

WB_BASE_URL = "https://advert-api.wildberries.ru"
WB_CAMPAIGNS_URL = f"{WB_BASE_URL}/adv/v1/promotion/count"
WB_FULLSTATS_URL = f"{WB_BASE_URL}/adv/v3/fullstats"

# API limit: 50 campaign IDs per request
BATCH_SIZE = 50
# WB rate limit: 3 req/min with 20-sec interval → wait 21 s between batches
RATE_LIMIT_SLEEP = 21

S3_ENDPOINT_URL = os.getenv("WB_S3_ENDPOINT_URL", "http://minio:9000")
S3_ACCESS_KEY = os.getenv("WB_S3_ACCESS_KEY", "minioadmin")
S3_SECRET_KEY = os.getenv("WB_S3_SECRET_KEY", "minioadmin123")
S3_BUCKET = os.getenv("WB_S3_BUCKET", "raw")

POSTGRES_CONN_ID = "postgres_analytics_new_conn"

# ─── S3 helpers ────────────────────────────────────────────────────────────────


def _s3_client():
    return boto3.client(
        "s3",
        endpoint_url=S3_ENDPOINT_URL,
        aws_access_key_id=S3_ACCESS_KEY,
        aws_secret_access_key=S3_SECRET_KEY,
        config=Config(signature_version="s3v4"),
        region_name="us-east-1",
    )


def _ensure_bucket(client) -> None:
    try:
        client.head_bucket(Bucket=S3_BUCKET)
    except ClientError as exc:
        code = exc.response["Error"]["Code"]
        if code in ("404", "NoSuchBucket"):
            client.create_bucket(Bucket=S3_BUCKET)
        else:
            raise


def _s3_prefix(legal_entity: str, date_str: str, run_id: str) -> str:
    safe_run_id = run_id.replace(":", "-").replace("+", "Z")
    return (
        f"marketplace={MARKETPLACE}"
        f"/entity={ENTITY}"
        f"/api_version={API_VERSION}"
        f"/schema_version={SCHEMA_VERSION}"
        f"/seller_id={legal_entity}"
        f"/date={date_str}"
        f"/run_id={safe_run_id}"
    )


def _put_gzip_json(client, key: str, data: list) -> None:
    buf = BytesIO()
    with gzip.GzipFile(fileobj=buf, mode="wb") as gz:
        gz.write(json.dumps(data, ensure_ascii=False).encode())
    buf.seek(0)
    client.put_object(
        Bucket=S3_BUCKET,
        Key=key,
        Body=buf,
        ContentEncoding="gzip",
        ContentType="application/json",
    )


def _put_json(client, key: str, data: dict) -> None:
    client.put_object(
        Bucket=S3_BUCKET,
        Key=key,
        Body=json.dumps(data, ensure_ascii=False, indent=2).encode(),
        ContentType="application/json",
    )


def _put_success(client, key: str) -> None:
    client.put_object(Bucket=S3_BUCKET, Key=key, Body=b"", ContentType="text/plain")


# ─── WB API helpers ────────────────────────────────────────────────────────────


def _wb_headers(api_key: str) -> dict:
    return {"Authorization": api_key, "Content-Type": "application/json"}


def _get_active_campaign_ids(api_key: str) -> list[int]:
    """
    Возвращает ID всех активных кампаний (статусы 7, 9, 11) для аккаунта.

    Использует POST /adv/v1/promotion/adverts — endpoint возвращает список
    кампаний по фильтру статусов.
    """
    url = f"{WB_BASE_URL}/adv/v1/promotion/adverts"
    # Статусы: 7 — кампания завершена, 9 — активна, 11 — на паузе
    payload = [{"status": s} for s in (7, 9, 11)]
    resp = requests.post(url, headers=_wb_headers(api_key), json=payload, timeout=30)
    if resp.status_code == 204:
        return []
    resp.raise_for_status()
    campaigns = resp.json() or []
    return [c["advertId"] for c in campaigns if "advertId" in c]


def _fetch_fullstats_batch(
    api_key: str,
    campaign_ids: list[int],
    begin_date: str,
    end_date: str,
) -> list:
    """Загружает fullstats батчами по BATCH_SIZE кампаний."""
    all_records: list = []
    chunks = [
        campaign_ids[i : i + BATCH_SIZE]
        for i in range(0, len(campaign_ids), BATCH_SIZE)
    ]
    for idx, chunk in enumerate(chunks):
        if idx > 0:
            time.sleep(RATE_LIMIT_SLEEP)
        params = {
            "ids": ",".join(map(str, chunk)),
            "beginDate": begin_date,
            "endDate": end_date,
        }
        resp = requests.get(
            WB_FULLSTATS_URL,
            headers=_wb_headers(api_key),
            params=params,
            timeout=60,
        )
        resp.raise_for_status()
        all_records.extend(resp.json() or [])
        logger.info(
            "Batch %d/%d: %d campaigns → %d records",
            idx + 1,
            len(chunks),
            len(chunk),
            len(all_records),
        )
    return all_records


# ─── DB helper ─────────────────────────────────────────────────────────────────


def _select_from_db(sql: str) -> list[dict]:
    hook = PostgresHook(postgres_conn_id=POSTGRES_CONN_ID)
    engine = hook.get_sqlalchemy_engine()
    with engine.connect() as conn:
        result = conn.execute(text(sql))
        columns = list(result.keys())
        return [dict(zip(columns, row)) for row in result.fetchall()]


# ─── DAG ───────────────────────────────────────────────────────────────────────

with DAG(
    dag_id="wb_adv_fullstats",
    description="Парсинг /adv/v3/fullstats Wildberries → S3 (MinIO)",
    start_date=datetime(2026, 5, 1),
    schedule="0 3 * * *",
    catchup=False,
    default_args={
        "retries": 3,
        "retry_delay": timedelta(minutes=5),
        "retry_exponential_backoff": True,
    },
    tags=["wildberries", "adv", "raw"],
) as dag:

    @task
    def get_api_keys() -> list[dict]:
        """
        Возвращает список активных API-ключей из БД.

        Каждый элемент — dict с полями:
          legal_entity (str), api_key (str)

        Примечание: если ID кампаний хранятся в отдельной таблице,
        можно добавить JOIN и убрать шаг _get_active_campaign_ids в fetch_and_save.
        """
        query = """
            SELECT legal_entity, api_key
            FROM api_keys_wb
            WHERE (expiration_time AT TIME ZONE 'UTC') >= NOW()
        """
        records = _select_from_db(query)
        logger.info("Loaded %d active API keys", len(records))
        return records

    @task
    def fetch_and_save(key_record: dict, **context) -> str:
        """
        Динамическая таска на каждый API-ключ:
          1. Получает ID активных кампаний через WB API.
          2. Загружает fullstats батчами по 50 кампаний.
          3. Сохраняет в S3:
               part-000001.json.gz — данные
               _metadata.json      — метаинформация прогона
               _SUCCESS            — маркер успешного завершения
        """
        legal_entity: str = key_record["legal_entity"]
        api_key: str = key_record["api_key"]

        # Определяем период: вчера → сегодня (можно скорректировать)
        data_interval_start = context.get("data_interval_start") or datetime.utcnow()
        date_str = data_interval_start.strftime("%Y-%m-%d")
        begin_date = (data_interval_start - timedelta(days=1)).strftime("%Y-%m-%d")
        end_date = date_str
        run_id: str = context.get("run_id", f"manual__{date_str}")

        logger.info("Processing seller_id=%s | period=%s → %s", legal_entity, begin_date, end_date)

        # 1. Получаем ID кампаний
        campaign_ids = _get_active_campaign_ids(api_key)
        if not campaign_ids:
            logger.warning("seller_id=%s: no active campaigns, skipping", legal_entity)
            return f"skipped:{legal_entity}"

        logger.info("seller_id=%s: found %d campaign IDs", legal_entity, len(campaign_ids))

        # 2. Загружаем статистику
        records = _fetch_fullstats_batch(api_key, campaign_ids, begin_date, end_date)
        logger.info("seller_id=%s: fetched %d stat records", legal_entity, len(records))

        # 3. Сохраняем в S3
        s3 = _s3_client()
        _ensure_bucket(s3)

        prefix = _s3_prefix(legal_entity, date_str, run_id)

        _put_gzip_json(s3, f"{prefix}/part-000001.json.gz", records)
        _put_json(
            s3,
            f"{prefix}/_metadata.json",
            {
                "marketplace": MARKETPLACE,
                "entity": ENTITY,
                "api_version": API_VERSION,
                "schema_version": SCHEMA_VERSION,
                "seller_id": legal_entity,
                "date": date_str,
                "begin_date": begin_date,
                "end_date": end_date,
                "run_id": run_id,
                "campaign_count": len(campaign_ids),
                "record_count": len(records),
                "created_at": datetime.utcnow().isoformat() + "Z",
            },
        )
        _put_success(s3, f"{prefix}/_SUCCESS")

        s3_path = f"s3://{S3_BUCKET}/{prefix}/"
        logger.info("seller_id=%s: saved to %s", legal_entity, s3_path)
        return s3_path

    # Динамически создаём таску на каждый API-ключ
    keys = get_api_keys()
    fetch_and_save.expand(key_record=keys)
