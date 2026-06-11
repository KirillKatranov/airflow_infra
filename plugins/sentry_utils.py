"""
Generic Sentry instrumentation helpers for Airflow tasks.

Marketplace-agnostic: provides a `@sentry_capture_task_errors` decorator,
a `sentry_task_scope` context manager for per-task isolation (important for
dynamically mapped tasks running in the same process), and a
`raise_for_status_with_sentry` helper for capturing structured HTTP error
context.

Relies on Airflow's built-in Sentry integration (airflow.cfg `[sentry]`) —
DAG/plugin code must never call `sentry_sdk.init()`.
"""

from __future__ import annotations

import functools
import logging
from contextlib import contextmanager
from typing import Any, Callable

import requests
import sentry_sdk

logger = logging.getLogger(__name__)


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
    """Decorator for `@task` callables: on exception, tag/capture/flush, then re-raise."""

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


def sentry_is_active() -> bool:
    """
    True if Sentry SDK is initialized in the current process.

    Relies on Airflow's global Sentry integration (airflow.cfg `[sentry]`);
    avoid calling sentry_sdk.init() to prevent double-init.
    """
    try:
        return sentry_sdk.Hub.current.client is not None
    except Exception:
        return False


@contextmanager
def sentry_task_scope(dag_id: str, task_id: str, **tags: str):
    """Изоляция тегов/контекста между параллельными mapped-тасками."""
    if not sentry_is_active():
        yield
        return
    with sentry_sdk.isolation_scope() as scope:
        scope.set_tag("airflow_dag", dag_id)
        scope.set_tag("airflow_task", task_id)
        for k, v in tags.items():
            if v is not None:
                scope.set_tag(k, str(v))
        yield


def raise_for_status_with_sentry(
    resp: requests.Response,
    *,
    source: str,
    endpoint: str,
    extra: dict[str, Any] | None = None,
) -> None:
    """raise_for_status + структурированный контекст HTTP-ответа в Sentry (без секретов)."""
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
        sentry_sdk.set_context(source, ctx)
        raise
