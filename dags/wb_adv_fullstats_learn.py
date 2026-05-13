"""
Учебный DAG: `wb_adv_fullstats_learn`
===================================

Цель
----
Этот DAG — “песочница” для изучения Sentry в Airflow:
- как отправлять **сообщения** (capture_message);
- как отправлять **обработанные исключения** (capture_exception);
- как выглядят **необработанные исключения** (когда таска падает; на тасках стоит
  декоратор ``wb_sentry.sentry_capture_task_errors`` для гарантированной отправки);
- как добавлять **breadcrumbs** (след действий до ошибки);
- как прикручивать **tags / context / user**;
- как эмулировать типовые ошибки “интеграций” (HTTP/S3/DB) без реальных зависимостей.

Важно про инициализацию Sentry
------------------------------
В Airflow Sentry обычно инициализируется глобально через `airflow.cfg` (`[sentry]`),
а не внутри DAG-файлов. Поэтому этот DAG **не вызывает** `sentry_sdk.init()`,
а лишь проверяет — активен ли Sentry SDK в процессе воркера.

Как включить отправку в Sentry:
- настройте Sentry в `airflow.cfg` (секция `[sentry]`), либо через переменные окружения,
  как у вас принято в проекте;
- убедитесь, что воркеры перезапущены (чтобы подхватили конфиг).
"""

from __future__ import annotations

import logging
import os
import random
import time
from contextlib import contextmanager
from datetime import datetime, timedelta
from typing import Any

import sentry_sdk
import wb_sentry
from airflow.sdk import DAG, task
from botocore.exceptions import ClientError

logger = logging.getLogger(__name__)

DAG_ID = "wb_adv_fullstats_learn"


def _sentry_is_active() -> bool:
    """
    True if Sentry SDK is initialized in the current process.

    Мы рассчитываем на глобальную интеграцию Airflow (airflow.cfg → [sentry]) и не
    вызываем sentry_sdk.init() из DAG, чтобы не получить “double init” и дубликаты.
    """
    try:
        active = sentry_sdk.Hub.current.client is not None
        if active:
            # Ensure scrubber is attached programmatically (do not rely on airflow.cfg before_send).
            wb_sentry.install_before_send()
        return active
    except Exception:
        return False


@contextmanager
def _sentry_task_scope(task_id: str, **tags: str):
    """
    Изоляция тегов/контекста между тасками.

    Почему это важно: Sentry использует “scope” (набор текущих тегов, контекста,
    breadcrumbs и т.п.). В Airflow одновременно может выполняться много задач, и
    если scope “общий”, то контекст одного таска может “протечь” в другой.

    `isolation_scope()` создаёт временный scope только на время блока `with`.
    """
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


def _capture_message(message: str, *, level: str = "info", **tags: str) -> None:
    """
    Безопасная отправка сообщения в Sentry.

    `capture_message()` создаёт Event в Sentry. Внутри Airflow это удобно для:
    - ручных “маркерных” событий (например, “данные пустые, но это не ошибка”);
    - предупреждений (level="warning");
    - диагностических сигналов.

    Если Sentry не активен — мы просто пишем в лог и продолжаем.
    """
    if not _sentry_is_active():
        logger.warning("Sentry inactive: would send message=%r level=%s tags=%s", message, level, tags)
        return
    with sentry_sdk.isolation_scope() as scope:
        scope.set_tag("airflow_dag", DAG_ID)
        for k, v in tags.items():
            if v is not None:
                scope.set_tag(k, str(v))
        sentry_sdk.capture_message(message, level=level)


def _fake_client_error(*, operation: str, code: str, message: str) -> ClientError:
    """
    Генерирует `botocore.exceptions.ClientError` без реального S3.

    Такой объект выглядит “как настоящий” для большинства обработчиков ошибок,
    поэтому это удобный способ потренироваться добавлять контекст и отправлять
    исключение в Sentry.
    """
    return ClientError(
        error_response={"Error": {"Code": code, "Message": message}},
        operation_name=operation,
    )


# ─── DAG ───────────────────────────────────────────────────────────────────────

with DAG(
    dag_id=DAG_ID,
    description="Учебный DAG: искусственные события/ошибки для Sentry",
    start_date=datetime(2026, 5, 1),
    schedule=None,
    catchup=False,
    default_args={"retries": 0},
    tags=["learn", "sentry"],
) as dag:

    @task
    @wb_sentry.sentry_capture_task_errors
    def sentry_env_info() -> dict[str, Any]:
        """
        Проверка “видит ли воркер Sentry”.

        Обычно Airflow-Sentry инициализируется при старте процесса воркера.
        Если переменные/конфиг изменились, но воркеры не перезапускали — SDK может
        быть неактивен, и события не будут уходить.
        """
        with _sentry_task_scope("sentry_env_info"):
            active = _sentry_is_active()
            info = {
                "sentry_active": active,
                "environment": os.getenv("SENTRY_ENVIRONMENT"),
                "release": os.getenv("SENTRY_RELEASE"),
                # DSN сюда обычно не логируем/не отправляем — это секрет.
            }
            sentry_sdk.set_context("learn_env", {k: v for k, v in info.items() if v is not None})
            logger.info("Sentry active=%s | env=%r | release=%r", active, info["environment"], info["release"])
            # Пример явного capture_exception внутри except (без re-raise) — отдельное событие.
            # «Сырые» ошибки из тела таски дополнительно ловит декоратор sentry_capture_task_errors.
            try:
                _ = 1 / 0
            except ZeroDivisionError:
                sentry_sdk.capture_exception()
                return info
            return info

    @task
    @wb_sentry.sentry_capture_task_errors
    def sentry_message_and_tags() -> None:
        """
        Пример: capture_message + tags/context/user.

        - tags: удобны для фильтрации в Sentry (по окружению/сервису/типу события).
        - context: произвольный JSON для диагностики (конфиг, параметры, ответы).
        - user: помогает привязывать события к конкретному пользователю/аккаунту.
        """
        with _sentry_task_scope("sentry_message_and_tags", demo="true"):
            sentry_sdk.set_tag("learn_example", "message")
            sentry_sdk.set_context(
                "learn_context",
                {
                    "now_utc": datetime.utcnow().isoformat() + "Z",
                    "random_seed": random.randint(1, 1_000_000),
                    "note": "Это искусственное событие для обучения.",
                },
            )
            sentry_sdk.set_user({"id": "demo-user-42", "username": "kirill-demo"})
            _capture_message("LEARN: Sentry message from Airflow task", level="info", example="message")

    @task
    @wb_sentry.sentry_capture_task_errors
    def sentry_breadcrumbs_then_handled_exception() -> None:
        """
        Пример: breadcrumbs → handled exception.

        Breadcrumb — это короткая запись “что происходило” перед ошибкой:
        - полезно для отладки последовательности действий;
        - в Sentry они показываются внутри конкретного event’а.

        Важно: breadcrumbs копятся в scope. Поэтому снова используем isolation_scope.
        """
        with _sentry_task_scope("sentry_breadcrumbs_then_handled_exception", example="breadcrumbs"):
            sentry_sdk.add_breadcrumb(category="learn.step", message="Start complex flow", level="info")
            sentry_sdk.add_breadcrumb(category="learn.step", message="Validated input", level="info")
            sentry_sdk.add_breadcrumb(category="learn.step", message="Calling external service (fake)", level="info")

            try:
                # Типовая “логическая” ошибка.
                int("not-a-number")
            except Exception as exc:
                # Мы перехватили исключение, значит таска может продолжить работу,
                # но событие всё равно уйдёт в Sentry как exception.
                sentry_sdk.set_tag("learn_example", "handled_exception")
                sentry_sdk.capture_exception(exc)

    @task
    @wb_sentry.sentry_capture_task_errors
    def sentry_fake_http_error_handled() -> None:
        """
        Пример: “HTTP ошибка” без реального HTTP.

        В боевом коде тут обычно был бы `requests.get()` + `raise_for_status()`,
        и при HTTPError вы хотите отправить:
        - endpoint / url
        - status_code
        - небольшой preview тела (но без секретов)
        """
        with _sentry_task_scope("sentry_fake_http_error_handled", example="http"):
            endpoint = "GET https://api.example.local/resource"
            sentry_sdk.set_context(
                "http",
                {
                    "endpoint": endpoint,
                    "status_code": 502,
                    "reason": "Bad Gateway (simulated)",
                    "body_preview": '{"error":"upstream unavailable"}',
                },
            )
            try:
                raise RuntimeError("HTTP 502 from upstream (simulated)")
            except Exception as exc:
                sentry_sdk.capture_exception(exc)

    @task
    @wb_sentry.sentry_capture_task_errors
    def sentry_fake_s3_client_error_handled() -> None:
        """
        Пример: типичная ошибка S3/MinIO в виде ClientError.

        На практике это, например:
        - NoSuchBucket
        - AccessDenied
        - SlowDown / Throttling

        Мы создаём такой exception “вручную” и показываем, как обогащать контекст.
        """
        with _sentry_task_scope("sentry_fake_s3_client_error_handled", example="s3"):
            exc = _fake_client_error(operation="PutObject", code="AccessDenied", message="Denied (simulated)")
            err = (exc.response or {}).get("Error") or {}
            sentry_sdk.set_context(
                "s3",
                {
                    "bucket": "raw",
                    "key": "learn/path/part-000001.json.gz",
                    "operation": "PutObject",
                    "error_code": err.get("Code"),
                    "error_message": err.get("Message"),
                },
            )
            sentry_sdk.capture_exception(exc)

    @task
    @wb_sentry.sentry_capture_task_errors
    def sentry_transaction_and_spans() -> None:
        """
        Пример: транзакции и спаны (performance).

        Работает, если в Sentry включён performance sampling (traces_sample_rate / sampler).
        Даже если sampling = 0, код останется безопасным.
        """
        with _sentry_task_scope("sentry_transaction_and_spans", example="performance"):
            if not _sentry_is_active():
                logger.warning("Sentry inactive: would create transaction/spans")
                return

            # Транзакцию удобно называть как “DAG.task”, чтобы быстро группировать.
            with sentry_sdk.start_transaction(op="airflow.task", name=f"{DAG_ID}.sentry_transaction_and_spans"):
                with sentry_sdk.start_span(op="learn.work", description="cpu work"):
                    total = 0
                    for i in range(50_000):
                        total += i * i
                    sentry_sdk.set_context("perf", {"cpu_total": total})

                with sentry_sdk.start_span(op="learn.work", description="io wait"):
                    time.sleep(0.2)

    @task
    @wb_sentry.sentry_capture_task_errors
    def sentry_unhandled_exception_demo() -> None:
        """
        Пример: необработанное исключение (таска падает).

        Отправка в Sentry делается декоратором ``wb_sentry.sentry_capture_task_errors``
        (``capture_exception`` + ``flush`` + проброс ошибки). Таска остаётся FAILED.

        ВНИМАНИЕ: эта таска специально падает и сделает DAG-run FAILED.
        Если хотите, чтобы DAG “зелёным” завершался — закомментируйте её вызов
        внизу файла.
        """
        with _sentry_task_scope("sentry_unhandled_exception_demo", example="unhandled"):
            sentry_sdk.add_breadcrumb(category="learn", message="About to crash (simulated)", level="warning")
            raise ValueError("LEARN: unhandled exception from Airflow task")

    env = sentry_env_info()
    msg = sentry_message_and_tags()
    crumbs = sentry_breadcrumbs_then_handled_exception()
    http_err = sentry_fake_http_error_handled()
    s3_err = sentry_fake_s3_client_error_handled()
    perf = sentry_transaction_and_spans()
    crash = sentry_unhandled_exception_demo()

    env >> msg >> crumbs >> http_err >> s3_err >> perf >> crash

