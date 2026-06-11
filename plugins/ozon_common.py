"""
Ozon Seller API helpers shared across Ozon raw-layer DAGs.

Provides auth headers, the cabinets/accounts Variable name, and a generic
cursor-pagination helper covering cursor-paginated endpoints such as
`/v4/product/info/stocks` (see dags/ozon_stocks.py).
"""

from __future__ import annotations

from typing import Any

import requests
from sentry_utils import raise_for_status_with_sentry

MARKETPLACE = "ozon"
OZON_BASE_URL = "https://api-seller.ozon.ru"

# Airflow Variable (JSON array of {legal_entity, client_id, api_key}) listing
# the seller cabinets to iterate over.
ACCOUNTS_VARIABLE = "ozon_accounts"


def ozon_headers(client_id: str, api_key: str) -> dict:
    return {"Client-Id": client_id, "Api-Key": api_key, "Content-Type": "application/json"}


def paginate_cursor(
    url: str,
    *,
    headers: dict,
    base_payload: dict[str, Any],
    limit: int = 1000,
    items_key: str = "items",
    cursor_key: str = "cursor",
    limit_key: str = "limit",
) -> list[dict]:
    """
    Постранично собирает все элементы курсорно-пагинируемого Ozon-эндпоинта:
    POST {**base_payload, limit_key: limit, cursor_key: cursor}, пока ответ
    содержит непустой items и непустой cursor.
    """
    all_items: list[dict] = []
    cursor = ""
    while True:
        payload = {**base_payload, limit_key: limit, cursor_key: cursor}
        resp = requests.post(url, headers=headers, json=payload, timeout=30)
        raise_for_status_with_sentry(
            resp,
            source="ozon_http",
            endpoint=url,
            extra={"cursor": cursor},
        )
        data = resp.json()
        items = data.get(items_key, [])
        if not items:
            break
        all_items.extend(items)
        cursor = data.get(cursor_key, "")
        if not cursor:
            break
    return all_items
