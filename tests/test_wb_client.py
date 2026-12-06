from __future__ import annotations

import json
from typing import Callable

import httpx
import pytest

from wb_sync.config import Settings
from wb_sync.logging_setup import REDACTED, ApiExchangeLogger
from wb_sync.wb_client import WBAuthError, WBClient, WBTransientError, WBWarehouseError
from tests.conftest import TEST_TOKEN


def test_cards_pagination_enforces_ascending_true_and_parses_multi_sku(
    make_settings: Callable[..., Settings],
) -> None:
    settings = make_settings()
    api_logger = ApiExchangeLogger(settings.log_dir, secret_token=settings.wb_api_token)
    seen_payloads: list[dict] = []

    def handler(request: httpx.Request) -> httpx.Response:
        body = json.loads(request.content.decode("utf-8"))
        seen_payloads.append(body)
        cursor = body["settings"]["cursor"]
        assert body["settings"]["sort"] == {"ascending": True}
        assert body["settings"]["filter"] == {"withPhoto": -1}

        if "nmID" not in cursor:
            cards = [
                {
                    "nmID": 100 + i,
                    "vendorCode": f"TS-{i:04d}",
                    "title": f"Item {i}",
                    "updatedAt": "2026-12-01T00:00:00Z",
                    "sizes": [{"chrtID": 1000 + i, "techSize": "M", "skus": [f"2000000000{i:03d}"]}],
                }
                for i in range(100)
            ]
            return httpx.Response(
                200,
                json={"cards": cards, "cursor": {"total": 100, "updatedAt": "2026-12-01T00:00:00Z", "nmID": 199}},
            )
        return httpx.Response(
            200,
            json={
                "cards": [
                    {
                        "nmID": 999,
                        "vendorCode": "TS-MULTI",
                        "title": "Multi",
                        "updatedAt": "2026-12-02T00:00:00Z",
                        "sizes": [{"chrtID": 5555, "techSize": "L", "skus": ["2111111111111", "2222222222222"]}],
                    }
                ],
                "cursor": {"total": 1},
            },
        )

    transport = httpx.MockTransport(handler)
    with httpx.Client(transport=transport) as http_client:
        wb = WBClient(settings, api_logger, client=http_client, sleep_fn=lambda _: None)
        snap = wb.get_all_cards()
    api_logger.close()

    assert len(seen_payloads) == 2
    assert snap.cards_count == 101
    assert snap.sku_to_chrt["2111111111111"] == 5555
    assert snap.sku_to_chrt["2222222222222"] == 5555
    assert snap.chrt_to_meta[5555].skus == ["2111111111111", "2222222222222"]


def test_select_warehouse_exact_and_missing(make_settings: Callable[..., Settings]) -> None:
    settings = make_settings()
    api_logger = ApiExchangeLogger(settings.log_dir, secret_token=settings.wb_api_token)

    def handler(_request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            200,
            json=[
                {"id": 848673, "name": "Склад Мытищи", "officeId": 431},
                {"id": 284463, "name": "Основной склад", "officeId": 459},
            ],
        )

    with httpx.Client(transport=httpx.MockTransport(handler)) as hc:
        wb = WBClient(settings, api_logger, client=hc, sleep_fn=lambda _: None)
        wh = wb.select_warehouse(warehouse_id=None, warehouse_name="Основной склад")
        assert wh.id == 284463

        with pytest.raises(WBWarehouseError):
            wb.select_warehouse(warehouse_id=None, warehouse_name="Несуществующий склад")
    api_logger.close()


def test_orders_pagination_and_status_filtering(make_settings: Callable[..., Settings]) -> None:
    settings = make_settings()
    api_logger = ApiExchangeLogger(settings.log_dir, secret_token=settings.wb_api_token)
    calls: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        calls.append(request.url.path)
        if request.url.path == "/api/v3/orders":
            # Sandbox quirk: next != 0 on partial final page (< limit) -> must NOT loop infinitely
            return httpx.Response(
                200,
                json={
                    "next": 999999,
                    "orders": [
                        {"id": 1, "warehouseId": 284463, "chrtId": 10, "skus": ["2001"]},  # new -> count
                        {"id": 2, "warehouseId": 284463, "chrtId": 10, "skus": ["2001"]},  # confirm -> count
                        {"id": 3, "warehouseId": 284463, "chrtId": 20, "skus": ["2002"]},  # complete -> ignore
                        {"id": 4, "warehouseId": 284463, "chrtId": 30, "skus": ["2003"]},  # confirm+canceled -> ignore
                        {"id": 5, "warehouseId": 848673, "chrtId": 10, "skus": ["2001"]},  # other warehouse -> ignore
                    ],
                },
            )
        if request.url.path == "/api/v3/orders/status":
            body = json.loads(request.content.decode("utf-8"))
            assert body["orders"] == [1, 2, 3, 4]
            return httpx.Response(
                200,
                json={
                    "orders": [
                        {"id": 1, "supplierStatus": "new", "wbStatus": "waiting"},
                        {"id": 2, "supplierStatus": "confirm", "wbStatus": "waiting"},
                        {"id": 3, "supplierStatus": "complete", "wbStatus": "sorted"},
                        {"id": 4, "supplierStatus": "confirm", "wbStatus": "canceled"},
                    ]
                },
            )
        raise AssertionError(f"Unexpected {request.url}")

    with httpx.Client(transport=httpx.MockTransport(handler)) as hc:
        wb = WBClient(settings, api_logger, client=hc, sleep_fn=lambda _: None)
        counts, total, sig = wb.get_unshipped_order_counts(284463)
    api_logger.close()

    assert calls == ["/api/v3/orders", "/api/v3/orders/status"]
    assert counts == {10: 2}
    assert total == 2
    assert len(sig) == 64


def test_update_stocks_retries_429_and_isolates_bad_item_via_binary_split(
    make_settings: Callable[..., Settings],
) -> None:
    settings = make_settings()
    api_logger = ApiExchangeLogger(settings.log_dir, secret_token=settings.wb_api_token)
    sleeps: list[float] = []
    attempts = {"count": 0}
    bad_chrt = 303

    def handler(request: httpx.Request) -> httpx.Response:
        attempts["count"] += 1
        body = json.loads(request.content.decode("utf-8"))
        chrts = [item["chrtId"] for item in body["stocks"]]

        # First call returns 429 with Retry header
        if attempts["count"] == 1:
            return httpx.Response(429, headers={"x-ratelimit-retry": "1.2"}, json={"message": "too fast"})

        if bad_chrt in chrts:
            return httpx.Response(400, json={"message": f"Invalid chrtId {bad_chrt}"})
        return httpx.Response(204)

    updates = [(101, 5), (202, 10), (bad_chrt, 7), (404, 0)]
    with httpx.Client(transport=httpx.MockTransport(handler)) as hc:
        wb = WBClient(settings, api_logger, client=hc, sleep_fn=sleeps.append)
        ok, err = wb.update_stocks(284463, updates)

    # Also test 401 hard fail without retries and 5xx exhaustion
    auth_calls = {"n": 0}

    def handler_401(_request: httpx.Request) -> httpx.Response:
        auth_calls["n"] += 1
        return httpx.Response(401, json={"error": f"bad token {TEST_TOKEN}"})

    with httpx.Client(transport=httpx.MockTransport(handler_401)) as hc:
        wb_auth = WBClient(settings, api_logger, client=hc, sleep_fn=lambda _: None)
        with pytest.raises(WBAuthError):
            wb_auth.ping()

    def handler_503(_request: httpx.Request) -> httpx.Response:
        return httpx.Response(503, text="Upstream down")

    with httpx.Client(transport=httpx.MockTransport(handler_503)) as hc:
        wb_503 = WBClient(settings, api_logger, client=hc, sleep_fn=lambda _: None)
        with pytest.raises(WBTransientError):
            wb_503.ping()

    log_text = api_logger.jsonl_path.read_text(encoding="utf-8")
    api_logger.close()

    assert ok == {101, 202, 404}
    assert set(err.keys()) == {bad_chrt}
    assert any(s >= 1.2 for s in sleeps)
    assert auth_calls["n"] == 1  # Never retries 401
    # Crucial security invariant: raw token NEVER hits logs
    assert TEST_TOKEN not in log_text
    assert REDACTED in log_text
