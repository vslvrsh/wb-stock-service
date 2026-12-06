from __future__ import annotations

import hashlib
import json
import logging
import time
from typing import Any, Callable, Iterable, Literal
from urllib.parse import urljoin

import httpx

from wb_sync.config import Settings
from wb_sync.logging_setup import ApiExchangeLogger
from wb_sync.models import CardMeta, CatalogSnapshot, WarehouseInfo

logger = logging.getLogger("wb_sync.wb_client")

DomainName = Literal["content", "marketplace", "common"]
UNSHIPPED_SUPPLIER_STATUSES = {"new", "confirm"}


class WBClientError(Exception):
    """Base exception for Wildberries API client errors."""


class WBAuthError(WBClientError):
    """Raised on missing token or 401/403 authentication errors."""


class WBRateLimitError(WBClientError):
    """Raised when 429 rate-limit retries are exhausted."""


class WBTransientError(WBClientError):
    """Raised when 5xx or network retries are exhausted."""


class WBWarehouseError(WBClientError):
    """Raised when target warehouse cannot be uniquely identified."""


def _parse_optional_float(value: str | None) -> float | None:
    if value is None:
        return None
    try:
        return float(value.strip())
    except ValueError:
        return None


def _parse_optional_int(value: str | None) -> int | None:
    if value is None:
        return None
    try:
        return int(float(value.strip()))
    except ValueError:
        return None


def _get_header_ci(headers: httpx.Headers | dict[str, str], name: str) -> str | None:
    target = name.lower()
    for k, v in headers.items():
        if k.lower() == target:
            return v
    return None


def _is_systemic_update_error(status_code: int, body_text: str) -> bool:
    """Detect errors affecting the whole warehouse/endpoint rather than single SKUs."""
    if status_code == 404:
        return True
    lower = body_text.lower()
    return any(
        marker in lower
        for marker in (
            "warehousenotfound",
            "warehouse not found",
            "склад не найден",
            "forbidden",
            "unauthorized",
        )
    )


class WBClient:
    """Rate-limit-aware Wildberries Seller API v3 client with full masked audit logging."""

    def __init__(
        self,
        settings: Settings,
        api_logger: ApiExchangeLogger,
        *,
        client: httpx.Client | None = None,
        sleep_fn: Callable[[float], None] = time.sleep,
        monotonic_fn: Callable[[], float] = time.monotonic,
    ) -> None:
        self.settings = settings
        self.api_logger = api_logger
        self._owns_client = client is None
        self._client = client or httpx.Client(timeout=settings.wb_request_timeout_sec)
        self._sleep = sleep_fn
        self._monotonic = monotonic_fn
        self._next_allowed_at: dict[DomainName, float] = {
            "content": 0.0,
            "marketplace": 0.0,
            "common": 0.0,
        }
        self.requests_count = 0

    def __enter__(self) -> WBClient:
        return self

    def __exit__(self, *args: object) -> None:
        self.close()

    def close(self) -> None:
        if self._owns_client:
            self._client.close()

    def reset_request_counter(self) -> None:
        self.requests_count = 0

    def _base_url(self, domain: DomainName) -> str:
        if domain == "content":
            return self.settings.wb_content_api_url
        if domain == "marketplace":
            return self.settings.wb_marketplace_api_url
        return self.settings.wb_common_api_url

    def _min_interval(self, domain: DomainName) -> float:
        if domain == "marketplace":
            return self.settings.wb_marketplace_min_interval_sec
        if domain == "content":
            return self.settings.wb_content_min_interval_sec
        return 0.25

    def _wait_for_slot(self, domain: DomainName) -> None:
        now = self._monotonic()
        wait = self._next_allowed_at[domain] - now
        if wait > 0:
            self._sleep(wait)

    def _update_rate_window(self, domain: DomainName, resp: httpx.Response) -> float:
        now = self._monotonic()
        min_gap = self._min_interval(domain)
        retry_hdr = _parse_optional_float(_get_header_ci(resp.headers, "x-ratelimit-retry"))
        reset_hdr = _parse_optional_float(_get_header_ci(resp.headers, "x-ratelimit-reset"))
        retry_after = _parse_optional_float(_get_header_ci(resp.headers, "retry-after"))
        remaining = _parse_optional_int(_get_header_ci(resp.headers, "x-ratelimit-remaining"))

        suggested_wait = 0.0
        for candidate in (retry_hdr, retry_after):
            if candidate is not None and candidate > 0:
                suggested_wait = max(suggested_wait, candidate)

        if resp.status_code == 429 or remaining == 0:
            if reset_hdr is not None and reset_hdr > 0:
                suggested_wait = max(suggested_wait, reset_hdr)
            cooldown = max(min_gap, suggested_wait)
            if cooldown > 0:
                cooldown += 0.05
            self._next_allowed_at[domain] = max(self._next_allowed_at[domain], now + cooldown)
            return cooldown

        self._next_allowed_at[domain] = max(self._next_allowed_at[domain], now + min_gap)
        return min_gap

    def _request(
        self,
        domain: DomainName,
        method: str,
        path: str,
        *,
        json_body: Any = None,
        params: dict[str, Any] | None = None,
        expected_statuses: Iterable[int] = (200, 204),
    ) -> httpx.Response:
        token = self.settings.wb_api_token.strip()
        if not token:
            raise WBAuthError("WB_API_TOKEN не задан")

        base = self._base_url(domain).rstrip("/") + "/"
        url = urljoin(base, path.lstrip("/"))
        headers = {"Authorization": token}
        expected = set(expected_statuses)
        max_attempts = self.settings.wb_max_retries
        last_error: Exception | None = None

        for attempt in range(1, max_attempts + 1):
            self._wait_for_slot(domain)
            req_headers = dict(headers)
            if json_body is not None:
                req_headers["Content-Type"] = "application/json"

            start = self._monotonic()
            self.requests_count += 1
            try:
                resp = self._client.request(
                    method,
                    url,
                    headers=req_headers,
                    json=json_body,
                    params=params,
                )
            except httpx.RequestError as exc:
                dur_ms = int((self._monotonic() - start) * 1000)
                self.api_logger.log_exchange(
                    method=method,
                    url=url,
                    request_headers=req_headers,
                    request_body=json_body if json_body is not None else params,
                    response_status=None,
                    response_headers=None,
                    response_body="",
                    duration_ms=dur_ms,
                    attempt=attempt,
                    error=str(exc),
                )
                last_error = exc
                if attempt < max_attempts:
                    backoff = min(8.0, 0.5 * (2 ** (attempt - 1)))
                    self._sleep(backoff)
                    continue
                raise WBTransientError(f"Сетевая ошибка при обращении к WB API ({url}): {exc}") from exc

            dur_ms = int((self._monotonic() - start) * 1000)
            body_text = resp.text
            self.api_logger.log_exchange(
                method=method,
                url=url,
                request_headers=req_headers,
                request_body=json_body if json_body is not None else params,
                response_status=resp.status_code,
                response_headers=dict(resp.headers),
                response_body=body_text,
                duration_ms=dur_ms,
                attempt=attempt,
            )

            cooldown = self._update_rate_window(domain, resp)

            if resp.status_code in (401, 403):
                raise WBAuthError(
                    f"Ошибка авторизации WB API (HTTP {resp.status_code}) на {method} {path}: проверьте WB_API_TOKEN"
                )

            if resp.status_code == 429:
                if attempt < max_attempts:
                    wait = max(cooldown, 0.5 * (2 ** (attempt - 1)))
                    logger.warning(
                        "WB API 429 на %s %s (попытка %s/%s), ждём %.2fс",
                        method,
                        path,
                        attempt,
                        max_attempts,
                        wait,
                    )
                    self._sleep(wait)
                    continue
                raise WBRateLimitError(
                    f"Превышен лимит запросов WB API (HTTP 429) на {method} {path} после {max_attempts} попыток"
                )

            if resp.status_code >= 500:
                if attempt < max_attempts:
                    backoff = max(self._min_interval(domain), min(8.0, 0.5 * (2 ** (attempt - 1))))
                    logger.warning(
                        "WB API HTTP %s на %s %s (попытка %s/%s), ретрай через %.2fс",
                        resp.status_code,
                        method,
                        path,
                        attempt,
                        max_attempts,
                        backoff,
                    )
                    self._sleep(backoff)
                    continue
                raise WBTransientError(
                    f"Ошибка сервера WB API HTTP {resp.status_code} на {method} {path}: {body_text[:250]}"
                )

            if resp.status_code in expected or 400 <= resp.status_code < 500:
                return resp

            return resp

        raise WBTransientError(f"Не удалось выполнить запрос {method} {path}: {last_error}")

    def ping(self) -> dict[str, Any]:
        resp = self._request("common", "GET", "/ping", expected_statuses=(200,))
        if resp.status_code != 200:
            raise WBClientError(f"GET /ping вернул HTTP {resp.status_code}: {resp.text[:200]}")
        return resp.json()

    def get_warehouses(self) -> list[WarehouseInfo]:
        resp = self._request("marketplace", "GET", "/api/v3/warehouses", expected_statuses=(200,))
        if resp.status_code != 200:
            raise WBClientError(f"GET /api/v3/warehouses вернул HTTP {resp.status_code}: {resp.text[:250]}")
        raw = resp.json()
        rows = raw.get("warehouses", raw) if isinstance(raw, dict) else raw
        warehouses: list[WarehouseInfo] = []
        for item in rows:
            warehouses.append(
                WarehouseInfo(
                    id=int(item["id"]),
                    name=str(item.get("name", "")),
                    office_id=int(item.get("officeId", 0) or 0),
                    cargo_type=int(item.get("cargoType", 0) or 0),
                    delivery_type=int(item.get("deliveryType", 0) or 0),
                )
            )
        return warehouses

    def select_warehouse(
        self,
        *,
        warehouse_id: int | None,
        warehouse_name: str,
    ) -> WarehouseInfo:
        warehouses = self.get_warehouses()
        if not warehouses:
            raise WBWarehouseError("В кабинете WB не найдено ни одного FBS-склада")

        if warehouse_id is not None:
            for wh in warehouses:
                if wh.id == warehouse_id:
                    return wh
            available = ", ".join(f"{w.name} ({w.id})" for w in warehouses)
            raise WBWarehouseError(
                f"Целевой склад ID={warehouse_id} не найден в кабинете. Доступные: {available}"
            )

        target_name = warehouse_name.strip()
        exact = [wh for wh in warehouses if wh.name.strip() == target_name]
        if len(exact) == 1:
            return exact[0]
        if len(exact) > 1:
            ids = ", ".join(str(w.id) for w in exact)
            raise WBWarehouseError(
                f"Найдено несколько складов с именем {target_name!r} (ID: {ids}) — задайте WB_WAREHOUSE_ID явно"
            )

        ci_matches = [wh for wh in warehouses if wh.name.strip().lower() == target_name.lower()]
        if len(ci_matches) == 1:
            return ci_matches[0]

        available = ", ".join(f"{w.name} ({w.id})" for w in warehouses)
        raise WBWarehouseError(
            f"Целевой склад {target_name!r} не найден. Доступные склады: {available}"
        )

    def get_all_cards(self) -> CatalogSnapshot:
        """Fetch entire seller catalog.

        NOTE: Must explicitly pass sort.ascending=True because default descending sort
        on the WB sandbox silently drops a subset of active cards across pages.
        """
        cursor: dict[str, Any] = {"limit": 100}
        seen_cursors: set[tuple[Any, Any]] = set()
        sku_to_chrt: dict[str, int] = {}
        chrt_to_meta: dict[int, CardMeta] = {}
        cards_count = 0

        while True:
            payload = {
                "settings": {
                    "cursor": cursor,
                    "sort": {"ascending": True},
                    "filter": {"withPhoto": -1},
                }
            }
            resp = self._request(
                "content",
                "POST",
                "/content/v2/get/cards/list",
                json_body=payload,
                expected_statuses=(200,),
            )
            if resp.status_code != 200:
                raise WBClientError(
                    f"POST /content/v2/get/cards/list вернул HTTP {resp.status_code}: {resp.text[:300]}"
                )
            data = resp.json()
            batch = data.get("cards", [])
            resp_cursor = data.get("cursor", {}) or {}
            cards_count += len(batch)

            for card in batch:
                nm_id = int(card.get("nmID") or card.get("nmId") or 0)
                vendor_code = str(card.get("vendorCode", ""))
                title = str(card.get("title", ""))
                for sz in card.get("sizes", []):
                    raw_chrt = sz.get("chrtID") if "chrtID" in sz else sz.get("chrtId")
                    if raw_chrt is None:
                        continue
                    chrt_id = int(raw_chrt)
                    skus = [str(s).strip() for s in (sz.get("skus") or []) if str(s).strip()]
                    chrt_to_meta[chrt_id] = CardMeta(
                        chrt_id=chrt_id,
                        nm_id=nm_id,
                        vendor_code=vendor_code,
                        title=title,
                        tech_size=str(sz.get("techSize", "")),
                        skus=skus,
                    )
                    for sku in skus:
                        sku_to_chrt[sku] = chrt_id

            total_in_page = int(resp_cursor.get("total", len(batch)) or 0)
            if not batch or total_in_page < 100:
                break

            next_key = (resp_cursor.get("updatedAt"), resp_cursor.get("nmID"))
            if not next_key[0] or not next_key[1] or next_key in seen_cursors:
                break
            seen_cursors.add(next_key)
            cursor = {
                "limit": 100,
                "updatedAt": next_key[0],
                "nmID": next_key[1],
            }

        return CatalogSnapshot(
            cards_count=cards_count,
            sku_to_chrt=sku_to_chrt,
            chrt_to_meta=chrt_to_meta,
            fetched_at=time.time(),
        )

    def get_unshipped_order_counts(
        self,
        warehouse_id: int,
        sku_to_chrt: dict[str, int] | None = None,
    ) -> tuple[dict[int, int], int, str]:
        """Return (unshipped count per chrtId on target warehouse, total order count, signature)."""
        all_target_orders: list[dict[str, Any]] = []
        nxt = 0
        limit = 1000
        seen_next: set[int] = set()

        while True:
            resp = self._request(
                "marketplace",
                "GET",
                "/api/v3/orders",
                params={"limit": limit, "next": nxt},
                expected_statuses=(200,),
            )
            if resp.status_code != 200:
                raise WBClientError(
                    f"GET /api/v3/orders вернул HTTP {resp.status_code}: {resp.text[:300]}"
                )
            data = resp.json()
            batch = data.get("orders", [])
            for order in batch:
                if int(order.get("warehouseId", -1)) == warehouse_id:
                    all_target_orders.append(order)

            new_next = int(data.get("next", 0) or 0)
            # Sandbox returns non-zero next even on the last partial page, so also check len(batch) < limit
            if not batch or len(batch) < limit or new_next == 0 or new_next == nxt or new_next in seen_next:
                break
            seen_next.add(new_next)
            nxt = new_next

        if not all_target_orders:
            return {}, 0, hashlib.sha256(b"").hexdigest()

        order_ids = [int(o["id"]) for o in all_target_orders]
        statuses: dict[int, tuple[str, str]] = {}
        chunk_size = self.settings.wb_batch_size
        for i in range(0, len(order_ids), chunk_size):
            chunk = order_ids[i : i + chunk_size]
            resp = self._request(
                "marketplace",
                "POST",
                "/api/v3/orders/status",
                json_body={"orders": chunk},
                expected_statuses=(200,),
            )
            if resp.status_code != 200:
                raise WBClientError(
                    f"POST /api/v3/orders/status вернул HTTP {resp.status_code}: {resp.text[:300]}"
                )
            for item in resp.json().get("orders", []):
                oid = int(item["id"])
                statuses[oid] = (
                    str(item.get("supplierStatus", "")).lower(),
                    str(item.get("wbStatus", "")).lower(),
                )

        counts_by_chrt: dict[int, int] = {}
        total_unshipped = 0
        for order in all_target_orders:
            oid = int(order["id"])
            supplier_status, wb_status = statuses.get(oid, ("", ""))
            if supplier_status not in UNSHIPPED_SUPPLIER_STATUSES or wb_status == "canceled":
                continue

            raw_chrt = order.get("chrtId") if "chrtId" in order else order.get("chrtID")
            chrt_id: int | None = int(raw_chrt) if raw_chrt is not None else None
            if chrt_id is None and sku_to_chrt:
                for sku in order.get("skus") or []:
                    if str(sku) in sku_to_chrt:
                        chrt_id = sku_to_chrt[str(sku)]
                        break

            if chrt_id is None:
                logger.warning("Не удалось определить chrtId для неотгруженного заказа %s", oid)
                continue

            counts_by_chrt[chrt_id] = counts_by_chrt.get(chrt_id, 0) + 1
            total_unshipped += 1

        sig_payload = json.dumps(sorted(counts_by_chrt.items()), separators=(",", ":")).encode("utf-8")
        signature = hashlib.sha256(sig_payload).hexdigest()
        return counts_by_chrt, total_unshipped, signature

    def get_stocks(self, warehouse_id: int, chrt_ids: list[int]) -> dict[int, int]:
        stocks: dict[int, int] = {}
        chunk_size = self.settings.wb_batch_size
        for i in range(0, len(chrt_ids), chunk_size):
            chunk = chrt_ids[i : i + chunk_size]
            resp = self._request(
                "marketplace",
                "POST",
                f"/api/v3/stocks/{warehouse_id}",
                json_body={"chrtIds": chunk},
                expected_statuses=(200,),
            )
            if resp.status_code != 200:
                raise WBClientError(
                    f"POST /api/v3/stocks/{warehouse_id} вернул HTTP {resp.status_code}: {resp.text[:300]}"
                )
            for item in resp.json().get("stocks", []):
                raw_chrt = item.get("chrtId") if "chrtId" in item else item.get("chrtID")
                if raw_chrt is not None:
                    stocks[int(raw_chrt)] = int(item["amount"])
        return stocks

    def update_stocks(
        self,
        warehouse_id: int,
        updates: list[tuple[int, int]],
    ) -> tuple[set[int], dict[int, str]]:
        """Push stock updates in batches <= 1000, isolating item-level 4xx failures via binary split."""
        succeeded: set[int] = set()
        failed: dict[int, str] = {}
        chunk_size = self.settings.wb_batch_size

        for i in range(0, len(updates), chunk_size):
            chunk = updates[i : i + chunk_size]
            chunk_ok, chunk_err = self._send_update_chunk(warehouse_id, chunk)
            succeeded.update(chunk_ok)
            failed.update(chunk_err)

        return succeeded, failed

    def _send_update_chunk(
        self,
        warehouse_id: int,
        chunk: list[tuple[int, int]],
        *,
        leaf_error_budget: list[int] | None = None,
    ) -> tuple[set[int], dict[int, str]]:
        if not chunk:
            return set(), {}
        if leaf_error_budget is None:
            leaf_error_budget = [25]

        payload = {"stocks": [{"chrtId": chrt_id, "amount": amount} for chrt_id, amount in chunk]}
        resp = self._request(
            "marketplace",
            "PUT",
            f"/api/v3/stocks/{warehouse_id}",
            json_body=payload,
            expected_statuses=(200, 204),
        )
        if resp.status_code in (200, 204):
            return {ch for ch, _ in chunk}, {}

        err_msg = f"HTTP {resp.status_code}: {resp.text[:300]}"
        if len(chunk) == 1:
            leaf_error_budget[0] -= 1
            return set(), {chunk[0][0]: err_msg}

        if _is_systemic_update_error(resp.status_code, resp.text) or leaf_error_budget[0] <= 0:
            return set(), {ch: err_msg for ch, _ in chunk}

        # Isolate item-level 4xx without blocking healthy SKUs in the same batch
        mid = len(chunk) // 2
        ok_left, err_left = self._send_update_chunk(
            warehouse_id,
            chunk[:mid],
            leaf_error_budget=leaf_error_budget,
        )
        ok_right, err_right = self._send_update_chunk(
            warehouse_id,
            chunk[mid:],
            leaf_error_budget=leaf_error_budget,
        )
        return ok_left | ok_right, {**err_left, **err_right}
