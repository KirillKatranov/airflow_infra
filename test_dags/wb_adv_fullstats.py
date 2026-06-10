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

Для отправки ошибок в Sentry (sentry.io): задайте SENTRY_DSN
  (Project → Settings → Client Keys). Опционально: SENTRY_ENVIRONMENT, SENTRY_RELEASE.

Таски обёрнуты в ``wb_sentry.sentry_capture_task_errors`` под ``@task``, чтобы
исключения, «вырвавшиеся» из callable, гарантированно уходили в Sentry (flush + re-raise).
"""

from __future__ import annotations

import functools
import gzip
import json
import logging
import os
import time
from contextlib import contextmanager
from datetime import datetime, timedelta
from io import BytesIO
from typing import Any, Callable

import boto3
import requests
import sentry_sdk
import wb_sentry
from airflow.sdk import DAG, task
from airflow.providers.postgres.hooks.postgres import PostgresHook
from botocore.client import Config
from botocore.exceptions import ClientError
from sqlalchemy import text



logger = logging.getLogger(__name__)

DAG_ID = "wb_adv_fullstats"

def _get_airflow_task_context() -> dict[str, Any] | None:
    get_ctx: Any = None
    try:
        from airflow.sdk import get_current_context as get_ctx  # type: ignore[attr-defined]
    except ImportError:
        try:
            from airflow.operators.python import get_current_context as get_ctx  # type: ignore[no-redef]
        except ImportError:
            return None
    try:
        return get_ctx()
    except Exception:
        return None

def _apply_airflow_scope_tags(*, task_name_fallback: str) -> None:
    """Merge Airflow identifiers into the current Sentry scope (keeps breadcrumbs/context)."""
    ctx = _get_airflow_task_context()
    if not ctx:
        sentry_sdk.set_tag("airflow_task_fn", task_name_fallback)
        return
    dag_run = ctx.get("dag_run")
    ti = ctx.get("ti")
    dag = ctx.get("dag")
    dag_id = getattr(dag_run, "dag_id", None)
    if dag_id is None and dag is not None:
        dag_id = getattr(dag, "dag_id", None)
    if isinstance(dag_id, str):
        sentry_sdk.set_tag("airflow_dag", dag_id)
    task_id = getattr(ti, "task_id", None)
    if isinstance(task_id, str):
        sentry_sdk.set_tag("airflow_task", task_id)
    else:
        sentry_sdk.set_tag("airflow_task_fn", task_name_fallback)
    run_id = getattr(dag_run, "run_id", None)
    if isinstance(run_id, str):
        sentry_sdk.set_tag("airflow_run_id", run_id)
    map_index = ctx.get("map_index")
    if map_index is None and ti is not None:
        map_index = getattr(ti, "map_index", None)
    if map_index is not None:
        sentry_sdk.set_tag("airflow_map_index", str(map_index))

def sentry_capture_task_errors(func: Callable) -> Callable:
    @functools.wraps(func)
    def wrapper(*args, **kwargs):
        try:
            return func(*args, **kwargs)
        except Exception:
            _apply_airflow_scope_tags(task_name_fallback=func.__name__)
            sentry_sdk.capture_exception()
            try:
                sentry_sdk.flush(timeout=10.0)
            except Exception:
                logger.debug("sentry flush failed", exc_info=True)
            raise

    return wrapper

def _sentry_is_active() -> bool:
    """
    True if Sentry SDK is initialized in the current process.

    We rely on Airflow's global Sentry integration (airflow.cfg [sentry]) and avoid
    calling sentry_sdk.init() from the DAG to prevent double-init and duplicates.
    """
    try:
        active = sentry_sdk.Hub.current.client is not None
        if active:
            wb_sentry.install_before_send()
        return active
    except Exception:
        return False



@contextmanager
def _sentry_task_scope(task_id: str, **tags: str):
    """Изоляция тегов/контекста между параллельными mapped-тасками."""
    if not _sentry_is_active():
        yield
        return
    with sentry_sdk.isolation_scope() as scope:
        scope.set_tag("airflow_dag", DAG_ID)
        scope.set_tag("airflow_task", task_id)
        for k, v in tags.items():
            if v is not None:
                scope.set_tag(k, str(v))
        yield


def _raise_for_status_with_sentry(
    resp: requests.Response,
    *,
    endpoint: str,
    extra: dict[str, Any] | None = None,
) -> None:
    """raise_for_status + контекст ответа WB в Sentry (без тела запроса с ключом)."""
    try:
        resp.raise_for_status()
    except requests.HTTPError:
        body_preview = ""
        try:
            body_preview = (resp.text or "")[:4096]
        except Exception:
            pass
        ctx: dict[str, Any] = {
            "endpoint": endpoint,
            "request_url": resp.url,
            "status_code": resp.status_code,
            "reason": getattr(resp, "reason", None),
            "content_type": resp.headers.get("Content-Type"),
            "body_preview": body_preview,
        }
        if extra:
            ctx.update(extra)
        sentry_sdk.set_context("wildberries_http", ctx)
        raise


# ─── Static config ─────────────────────────────────────────────────────────────

MARKETPLACE = "wildberries"
ENTITY = "adv_fullstats"
API_VERSION = "v3"
SCHEMA_VERSION = "2026-04-24"

WB_BASE_URL = "https://advert-api.wildberries.ru"
WB_UPD_URL = f"{WB_BASE_URL}/adv/v1/upd"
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


def _get_active_campaign_ids(api_key: str, date_from: str, date_to: str) -> list[int]:
    """
    Возвращает уникальные ID кампаний за период [date_from, date_to].

    Использует GET /adv/v1/upd (история фактических затрат); в каждой записи
    есть advertId, campName, advertStatus и др. Интервал API: от 1 до 31 дня.
    """
    resp = requests.get(
        WB_UPD_URL,
        headers=_wb_headers(api_key),
        params={"from": date_from, "to": date_to},
        timeout=30,
    )
    if resp.status_code == 204:
        return []
    _raise_for_status_with_sentry(resp, endpoint="GET /adv/v1/upd")
    rows = resp.json() or []
    seen: set[int] = set()
    out: list[int] = []
    for row in rows:
        aid = row.get("advertId")
        if aid is None:
            continue
        if aid not in seen:
            seen.add(aid)
            out.append(int(aid))
    return out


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
        _raise_for_status_with_sentry(
            resp,
            endpoint="GET /adv/v3/fullstats",
            extra={
                "batch_index": idx + 1,
                "batch_total": len(chunks),
                "campaigns_in_batch": len(chunk),
                "campaign_id_sample": chunk[:15],
            },
        )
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
    dag_id=DAG_ID,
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
    @sentry_capture_task_errors
    def get_api_keys() -> list[dict]:
        """
        Возвращает список активных API-ключей из БД.

        Каждый элемент — dict с полями:
          legal_entity (str), api_key (str)

        Примечание: если ID кампаний хранятся в отдельной таблице,
        можно добавить JOIN и убрать вызов _get_active_campaign_ids в fetch_and_save.
        """
        with _sentry_task_scope("get_api_keys"):
            query = """
                SELECT legal_entity, api_key
                FROM api_keys_wb
                WHERE (expiration_time AT TIME ZONE 'UTC') >= NOW()
            """
            sentry_sdk.set_context(
                "wb_adv_db",
                {"postgres_conn_id": POSTGRES_CONN_ID, "query": query.strip()},
            )
            records = _select_from_db(query)
            logger.info("Loaded %d active API keys", len(records))
            return records

    @task
    @sentry_capture_task_errors
    def fetch_and_save(key_record: dict, **context) -> str:
        """
        Динамическая таска на каждый API-ключ:
          1. Получает ID кампаний через GET /adv/v1/upd за тот же период, что и fullstats.
          2. Загружает fullstats батчами по 50 кампаний.
          3. Сохраняет в S3:
               part-000001.json.gz — данные
               _metadata.json      — метаинформация прогона
               _SUCCESS            — маркер успешного завершения
        """
        legal_entity: str = key_record["legal_entity"]
        api_key: str = key_record["api_key"]

        with _sentry_task_scope("fetch_and_save", seller_id=legal_entity):
            # Определяем период: вчера → сегодня (можно скорректировать)
            data_interval_start = context.get("data_interval_start") or datetime.utcnow()
            date_str = data_interval_start.strftime("%Y-%m-%d")
            begin_date = (data_interval_start - timedelta(days=1)).strftime("%Y-%m-%d")
            end_date = date_str
            run_id: str = context.get("run_id", f"manual__{date_str}")
            ti = context.get("ti")
            map_index = context.get("map_index")
            if map_index is None and ti is not None:
                map_index = getattr(ti, "map_index", None)

            sentry_sdk.set_context(
                "wb_adv_run",
                {
                    "legal_entity": legal_entity,
                    "date": date_str,
                    "begin_date": begin_date,
                    "end_date": end_date,
                    "run_id": run_id,
                    "map_index": map_index,
                    "postgres_conn_id": POSTGRES_CONN_ID,
                    "s3_bucket": S3_BUCKET,
                    "s3_endpoint_url": S3_ENDPOINT_URL,
                },
            )

            logger.info("Processing seller_id=%s | period=%s → %s", legal_entity, begin_date, end_date)

            # 1. Получаем ID кампаний (история затрат /adv/v1/upd за период fullstats)
            campaign_ids = _get_active_campaign_ids(api_key, begin_date, end_date)
            if not campaign_ids:
                logger.warning(
                    "seller_id=%s: no campaigns in /adv/v1/upd for %s…%s, skipping",
                    legal_entity,
                    begin_date,
                    end_date,
                )
                return f"skipped:{legal_entity}"

            logger.info("seller_id=%s: found %d campaign IDs", legal_entity, len(campaign_ids))

            # 2. Загружаем статистику
            records = _fetch_fullstats_batch(api_key, campaign_ids, begin_date, end_date)
            logger.info("seller_id=%s: fetched %d stat records", legal_entity, len(records))

            # 3. Сохраняем в S3
            try:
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
            except ClientError as exc:
                err = (exc.response or {}).get("Error") or {}
                sentry_sdk.set_context(
                    "s3_client",
                    {
                        "bucket": S3_BUCKET,
                        "error_code": err.get("Code"),
                        "error_message": err.get("Message"),
                    },
                )
                raise

            s3_path = f"s3://{S3_BUCKET}/{prefix}/"
            logger.info("seller_id=%s: saved to %s", legal_entity, s3_path)
            return s3_path

    # Динамически создаём таску на каждый API-ключ
    keys = get_api_keys()
    fetch_and_save.expand(key_record=keys)

