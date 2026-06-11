# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## Project overview

Личный Apache Airflow 3.2.1 проект для ETL-пайплайнов: парсинг данных маркетплейсов
(Wildberries, Ozon) в S3-совместимое хранилище (MinIO) и интеграция с Sentry для мониторинга
ошибок задач.

## Local environment & commands

Two separate dependency sets exist — keep them in sync manually when adding packages:

- **Local dev/IDE** (`pyproject.toml` + `uv.lock` + `.venv`, Python 3.14, managed by `uv`):
  used for IntelliSense and for running/debugging individual DAG files locally.
  - `uv sync` — install/update the local venv.
- **Docker stack** (`requirements.txt` + `Dockerfile`, based on `apache/airflow:3.2.1`,
  constraints pinned to Python 3.12): installed inside the actual Airflow containers.
  Adding a package a DAG needs at runtime means adding it to `requirements.txt`, then
  rebuilding (`docker compose up -d --build`).

### Running the Airflow stack (docker-compose)

- `docker compose up -d --build` — build and start the full stack.
- `docker compose down` — stop the stack.
- `docker compose logs -f airflow-scheduler` / `airflow-dag-processor` — check DAG import
  errors and scheduling logs.
- `docker exec -it <container> airflow dags list` / `airflow tasks test <dag_id> <task_id> <logical_date>`
  — run Airflow CLI commands inside a running container.

Services (defined in `docker-compose.yaml`, network `airflow_etl_net`):
- `airflow-webserver` — Airflow UI/API at `http://localhost:8082` (admin credentials from
  `.env`: `_AIRFLOW_WWW_USER_USERNAME` / `_AIRFLOW_WWW_USER_PASSWORD`).
- `airflow-scheduler`, `airflow-triggerer`, `airflow-dag-processor`, `airflow-worker` —
  standard Airflow 3 components, CeleryExecutor + FabAuthManager + basic_auth API backend.
- `redis` — Celery broker (`AIRFLOW__CELERY__BROKER_URL`); the Celery result backend is the
  `postgres` metadata DB (`AIRFLOW__CELERY__RESULT_BACKEND`).
- `postgres` — Airflow metadata DB, exposed on host port `5332`.
- `minio` / `minio-init` — S3-compatible storage at console port `9002`; bucket `raw` is
  auto-created on startup.

All Airflow services mount `./airflow.cfg`, `./dags`, `./logs`, `./plugins` — only
**`dags/`** is the real `DAGS_FOLDER` picked up by the scheduler/dag-processor.

### Debugging a single DAG locally

DAGs that end with `if __name__ == "__main__": dag.test()` (e.g.
`dags/sentry_message_smoke.py`, `test_dags/wb_adv_fullstats_learn.py`) can be run/debugged
directly via `python <path_to_dag>.py` or the VS Code launch configs in `.vscode/launch.json`
("Airflow: debug current DAG file" / "Airflow: debug sentry_message_smoke"), which set
`AIRFLOW_HOME` to the workspace root.

## Repository layout

- `dags/` — the **actual DAGS_FOLDER**, mounted into the containers: `sentry_message_smoke.py`
  and `ozon_stocks.py`. Only put DAGs here once they're ready to run against the live stack.
- `test_dags/` — **not mounted**; local sandbox for in-progress/learning DAGs (Sentry usage
  examples, dynamic task-mapping examples, the Wildberries advertising-stats pipeline).
  Promote a DAG to `dags/` when it's ready.
- `plugins/` — mounted into the containers, auto-added to `sys.path` (import as top-level
  modules, e.g. `import raw_storage`). Contains the shared, marketplace-agnostic modules:
  `sentry_utils.py` (task error-capture decorator/scope, see below), `raw_storage.py`
  (S3/MinIO raw-layer writer + Hive-prefix builder), `ozon_common.py` (Ozon Seller API
  helpers: auth headers, cursor pagination, accounts Variable name).
  `test_dags/wb_adv_fullstats_learn.py` imports a `wb_sentry` module expected to live here —
  it doesn't exist yet, so that DAG would fail to import if moved into `dags/` as-is.
- `files/` — untracked scratch folder with the original Ozon `get_stocks`/`OZON_ACCOUNTS`
  snippets that `dags/ozon_stocks.py` + the `ozon_accounts` Airflow Variable now supersede;
  kept only as a reference, not wired into any DAG.
- `airflow.cfg` — mounted to `/opt/airflow/airflow.cfg`; currently only configures `[sentry]`
  (`sentry_on=True`, DSN, `traces_sample_rate`, `debug`). Most values are overridable via
  `AIRFLOW__SENTRY__<OPTION>` env vars from `.env`.

## Sentry error-reporting pattern

Airflow's built-in Sentry integration is enabled via `airflow.cfg` `[sentry]` /
`SENTRY_DSN` — **DAG code must never call `sentry_sdk.init()`** (would double-init).
Canonical shared implementation: `plugins/sentry_utils.py` (used by `dags/ozon_stocks.py`).
Older inline copies of the same pattern: `dags/sentry_message_smoke.py`,
`test_dags/wb_adv_fullstats.py`, `test_dags/wb_adv_fullstats_learn.py`.

- Wrap `@task` callables with `sentry_utils.sentry_capture_task_errors`: on exception, it
  tags the event with dag/task/run_id/map_index, calls `sentry_sdk.capture_exception()` +
  `sentry_sdk.flush(timeout=...)`, then re-raises so the task instance still fails.
- Use `sentry_utils.sentry_task_scope(dag_id, task_id, **tags)` per task — especially for
  dynamically mapped tasks — so tags/breadcrumbs/context don't leak between parallel task
  instances running in the same process.
- Attach structured diagnostics via `sentry_sdk.set_context(...)` (HTTP endpoint/status, S3
  bucket/key, DB query) — never include secrets (API keys, DSNs) in logged/captured data.
  `sentry_utils.raise_for_status_with_sentry(resp, source=..., endpoint=..., extra=...)`
  covers the HTTP case.

## Raw-layer storage pattern (S3/MinIO)

`plugins/raw_storage.py` is the shared, marketplace-agnostic module for writing the raw
layer: `s3_client()` / `ensure_bucket()` (boto3, env vars `S3_ENDPOINT_URL` / `S3_ACCESS_KEY`
/ `S3_SECRET_KEY` / `S3_BUCKET`, default bucket `raw`), `build_prefix(...)` for the
Hive-partitioned key layout, and `put_gzip_json` / `put_json` / `put_success` writers.

`build_prefix` produces:
`marketplace=<>/entity=<>/api_version=<>/schema_version=<>/[<extra_parts...>/]seller_id=<>/date=<>/run_id=<safe_run_id>`,
written as `part-000001.json.gz` + `_metadata.json` + an empty `_SUCCESS` marker.
`extra_parts` adds extra partition segments (e.g. `{"params": "all"}` for different
parameter sets of the same endpoint).

## Marketplace ETL patterns

### Wildberries advertising stats

`test_dags/wb_adv_fullstats.py` (not in `dags/`, inline S3/Sentry helpers — refactor
candidate for `raw_storage`/`sentry_utils`):

1. `get_api_keys` task reads active API keys from Postgres
   (`postgres_conn_id="postgres_analytics_new_conn"`, table `api_keys_wb`, filtered on
   `expiration_time`).
2. `fetch_and_save.expand(key_record=keys)` dynamically maps one task per seller/API key.
3. Each mapped task fetches campaign IDs from WB `/adv/v1/upd`, then fullstats from
   `/adv/v3/fullstats` in batches of `BATCH_SIZE=50`, sleeping `RATE_LIMIT_SLEEP=21`s between
   batches (WB limit: 3 req/min).
4. Output is written to MinIO/S3 (via `boto3`, endpoint/keys from `WB_S3_*` env vars,
   default bucket `raw`) using a Hive-partitioned key layout:
   `marketplace=wildberries/entity=adv_fullstats/api_version=v3/schema_version=<SCHEMA_VERSION>/seller_id=<legal_entity>/date=<date>/run_id=<run_id>/part-000001.json.gz`
   plus `_metadata.json` and an empty `_SUCCESS` marker.

### Ozon stocks (and other Ozon endpoints)

`dags/ozon_stocks.py` is the reference for new Ozon raw-layer DAGs, built on the shared
`plugins/raw_storage.py` + `plugins/sentry_utils.py` + `plugins/ozon_common.py`:

1. `get_ozon_accounts` task reads the seller cabinets from the Airflow Variable
   `ozon_accounts` (JSON array of `{legal_entity, client_id, api_key}` —
   `ozon_common.ACCOUNTS_VARIABLE`).
2. Each endpoint module defines `PARAM_SETS` (named parameter sets, e.g.
   `{"name": "all", "filter": {"visibility": "ALL"}}`) and a `_fetch_*` helper built on
   `ozon_common.paginate_cursor(...)` (generic cursor pagination for Ozon endpoints).
3. `fetch_and_save.expand(account=accounts, param_set=PARAM_SETS)` dynamically maps one task
   per **(account, param_set)** pair — `.expand()` with multiple kwargs is a cross-product.
4. Output uses `raw_storage.build_prefix(..., extra_parts={"params": param_set["name"]})` so
   different parameter sets for the same endpoint don't collide:
   `marketplace=ozon/entity=stocks/api_version=v4/schema_version=<SCHEMA_VERSION>/params=<name>/seller_id=<legal_entity>/date=<date>/run_id=<run_id>/part-000001.json.gz`
   plus `_metadata.json` and an empty `_SUCCESS` marker.

New Ozon endpoints follow the same shape: a new `dags/ozon_<entity>.py` with its own
`PARAM_SETS`/`_fetch_*`, reusing `get_ozon_accounts`-style logic and the shared plugins.
