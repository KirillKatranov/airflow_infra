from __future__ import annotations

import functools
import logging
from collections.abc import Callable
from typing import Any, ParamSpec, TypeVar

import sentry_sdk

logger = logging.getLogger(__name__)

P = ParamSpec("P")
R = TypeVar("R")


def _sentry_client_active() -> bool:
    try:
        return sentry_sdk.Hub.current.client is not None
    except Exception:
        return False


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


def before_send(event: dict[str, Any], _hint: dict[str, Any]) -> dict[str, Any] | None:
    """
    Scrub common secrets from Sentry events globally.

    Runs for both Airflow-level and DAG-level captured errors.
    """

    request = event.get("request") or {}
    if isinstance(request, dict):
        headers = request.get("headers") or {}
        if isinstance(headers, dict):
            for name in list(headers.keys()):
                if str(name).lower() == "authorization":
                    headers[name] = "[Filtered]"

    crumbs = (event.get("breadcrumbs") or {}).get("values") or []
    for crumb in crumbs:
        data = crumb.get("data") or {}
        if isinstance(data, dict) and "headers" in data:
            hdrs = data["headers"]
            if isinstance(hdrs, dict):
                for hk in list(hdrs.keys()):
                    if str(hk).lower() == "authorization":
                        hdrs[hk] = "[Filtered]"

    return event


def install_before_send() -> bool:
    """
    Attach our `before_send` scrubber to the already-initialized Sentry client.

    Why: Airflow's `[sentry] before_send = dotted.path` gets forwarded as a string
    into sentry-sdk options in our setup, which breaks event sending.
    """
    client = sentry_sdk.Hub.current.client
    if client is None:
        return False

    # If Airflow put a string here (or anything non-callable), replace it.
    current = client.options.get("before_send")
    if current is before_send:
        return True
    if current is None or not callable(current):
        client.options["before_send"] = before_send
        return True

    # If some callable is already set, chain it so we don't break existing behavior.
    def _chained(event: dict[str, Any], hint: dict[str, Any]) -> dict[str, Any] | None:
        event = current(event, hint)
        if event is None:
            return None
        return before_send(event, hint)

    client.options["before_send"] = _chained
    return True


def sentry_capture_task_errors(func: Callable[P, R]) -> Callable[P, R]:
    """
    Wrap a TaskFlow callable so any escaping Exception is sent to Sentry before re-raise.

    Stack under ``@task`` (closest to ``def``) so Airflow still wraps the outer callable::

        @task
        @sentry_capture_task_errors
        def my_task(): ...

    Uses the **current** isolation scope when capturing so breadcrumbs/context from the
    task body stay attached. Calls :func:`install_before_send` when a client exists.

    If a task catches an exception, calls ``capture_exception()`` itself, then ``raise``
    the same error, Sentry may receive **two** events for one failure — prefer either
    the decorator *or* an explicit capture on that path, not both.
    """

    @functools.wraps(func)
    def wrapper(*args: P.args, **kwargs: P.kwargs) -> R:
        try:
            return func(*args, **kwargs)
        except Exception:
            if _sentry_client_active():
                install_before_send()
                _apply_airflow_scope_tags(task_name_fallback=func.__name__)
                sentry_sdk.capture_exception()
                try:
                    sentry_sdk.flush(timeout=10.0)
                except Exception:
                    logger.debug("sentry flush failed", exc_info=True)
            raise

    return wrapper
