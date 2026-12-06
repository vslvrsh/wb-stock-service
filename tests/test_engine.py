from __future__ import annotations

import json
import os
import time
from pathlib import Path
from typing import Any, Callable

import httpx

from wb_sync.alerts import AlertNotifier
from wb_sync.config import Settings
from wb_sync.engine import SyncEngine
from wb_sync.logging_setup import ApiExchangeLogger
from wb_sync.storage import StateStore
from wb_sync.wb_client import WBClient
from tests.conftest import write_csv


def _build_mock_wb(
    *,
    cards: list[dict[str, Any]],
    wh_stocks: dict[int, int],
    orders: list[dict[str, Any]] | None = None,
    order_statuses: list[dict[str, Any]] | None = None,
    put_log: list[tuple[int, dict[int, int]]] | None = None,
    other_wh_touched: list[int] | None = None,
) -> httpx.MockTransport:
    orders = orders or []
    order_statuses = order_statuses or []

    def handler(request: httpx.Request) -> httpx.Response:
        path = request.url.path
        if path == "/api/v3/warehouses":
            return httpx.Response(
                200,
                json=[
                    {"id": 848673, "name": "Склад Мытищи", "officeId": 431},
                    {"id": 284463, "name": "Основной склад", "officeId": 459},
                ],
            )
        if path == "/content/v2/get/cards/list":
            return httpx.Response(200, json={"cards": cards, "cursor": {"total": len(cards)}})
        if path == "/api/v3/orders":
            return httpx.Response(200, json={"next": 0, "orders": orders})
        if path == "/api/v3/orders/status":
            return httpx.Response(200, json={"orders": order_statuses})
        if path.startswith("/api/v3/stocks/"):
            wh_id = int(path.rsplit("/", 1)[-1])
            if wh_id != 284463 and other_wh_touched is not None:
                other_wh_touched.append(wh_id)
            body = json.loads(request.content.decode("utf-8"))
            if request.method == "POST":
                resp_stocks = [
                    {"chrtId": cid, "amount": wh_stocks[cid]}
                    for cid in body["chrtIds"]
                    if cid in wh_stocks
                ]
                return httpx.Response(200, json={"stocks": resp_stocks})
            if request.method == "PUT":
                pushed = {int(item["chrtId"]): int(item["amount"]) for item in body["stocks"]}
                if put_log is not None:
                    put_log.append((wh_id, pushed))
                wh_stocks.update(pushed)
                return httpx.Response(204)
        raise AssertionError(f"Unhandled request: {request.method} {path}")

    return httpx.MockTransport(handler)


def _sample_cards() -> list[dict[str, Any]]:
    return [
        # Single-SKU item matching diff
        {
            "nmID": 1,
            "vendorCode": "TS-001",
            "title": "One",
            "sizes": [{"chrtID": 1001, "techSize": "S", "skus": ["2000000000001"]}],
        },
        # Single-SKU item already up to date (unchanged)
        {
            "nmID": 2,
            "vendorCode": "TS-002",
            "title": "Two",
            "sizes": [{"chrtID": 1002, "techSize": "M", "skus": ["2000000000002"]}],
        },
        # Multi-SKU chrtId: two barcodes must be summed
        {
            "nmID": 3,
            "vendorCode": "TS-MULTI",
            "title": "Multi",
            "sizes": [{"chrtID": 1003, "techSize": "L", "skus": ["2000000000003", "2000000000004"]}],
        },
        # Multi-SKU with one broken barcode -> whole chrtId skipped!
        {
            "nmID": 4,
            "vendorCode": "TS-MULTIBAD",
            "title": "MultiBad",
            "sizes": [{"chrtID": 1004, "techSize": "XL", "skus": ["2000000000005", "2000000000006"]}],
        },
        # WB-only item absent from CSV -> MUST NOT BE TOUCHED
        {
            "nmID": 5,
            "vendorCode": "TEST-FT-001",
            "title": "Untouched",
            "sizes": [{"chrtID": 1005, "techSize": "M", "skus": ["2900000000009"]}],
        },
    ]


def test_engine_full_reconciliation_orders_multi_sku_and_fast_skip(
    make_settings: Callable[..., Settings],
) -> None:
    settings = make_settings(min_baseline_rows_for_guard=50)
    write_csv(
        settings.stocks_csv_path,
        [
            "баркод;остаток",
            "2000000000001;1",       # has 2 unshipped orders -> shortage clamped 0
            "2000000000002;10",      # matches WH 10 -> unchanged
            "2000000000003;4",       # multi-SKU 4 + 6 - 1 order = 9
            "2000000000004;6",
            "2000000000005;8",       # paired with broken 000006 -> skip chrt 1004!
            "2000000000006;н/д",
            "2999999999999;3",       # unknown barcode (not in WB cards)
        ],
    )
    wh_stocks = {1001: 1, 1002: 10, 1003: 5, 1004: 7, 1005: 42}
    orders = [
        {"id": 10, "warehouseId": 284463, "chrtId": 1001, "skus": ["2000000000001"]},
        {"id": 11, "warehouseId": 284463, "chrtId": 1001, "skus": ["2000000000001"]},
        {"id": 12, "warehouseId": 284463, "chrtId": 1003, "skus": ["2000000000003"]},
        {"id": 13, "warehouseId": 284463, "chrtId": 1002, "skus": ["2000000000002"]},  # complete -> ignore
        {"id": 14, "warehouseId": 848673, "chrtId": 1002, "skus": ["2000000000002"]},  # other WH -> ignore
    ]
    statuses = [
        {"id": 10, "supplierStatus": "new", "wbStatus": "waiting"},
        {"id": 11, "supplierStatus": "confirm", "wbStatus": "waiting"},
        {"id": 12, "supplierStatus": "new", "wbStatus": "waiting"},
        {"id": 13, "supplierStatus": "complete", "wbStatus": "sorted"},
    ]
    put_log: list[tuple[int, dict[int, int]]] = []
    other_wh: list[int] = []

    transport = _build_mock_wb(
        cards=_sample_cards(),
        wh_stocks=wh_stocks,
        orders=orders,
        order_statuses=statuses,
        put_log=put_log,
        other_wh_touched=other_wh,
    )
    store = StateStore(settings.db_path)
    api_logger = ApiExchangeLogger(settings.log_dir, secret_token=settings.wb_api_token)
    with httpx.Client(transport=transport) as hc:
        wb = WBClient(settings, api_logger, client=hc, sleep_fn=lambda _: None)
        engine = SyncEngine(settings, wb, store, AlertNotifier(settings))
        report = engine.run_once(trigger="test")
        assert len(put_log) == 1
        assert put_log[0] == (284463, {1001: 0, 1003: 9})  # 1002 unchanged, 1004 skipped, 1005 untouched!

        # Second run with identical file + identical orders fast-skips without PUT
        report_skip = engine.run_once(trigger="scheduled")
        assert len(put_log) == 1

        # Simulate a new incoming order on WB -> must wake up even though CSV is unchanged!
        orders.append({"id": 15, "warehouseId": 284463, "chrtId": 1002, "skus": ["2000000000002"]})
        statuses.append({"id": 15, "supplierStatus": "new", "wbStatus": "waiting"})
        report_new_order = engine.run_once(trigger="scheduled")

    api_logger.close()

    assert report.status == "success"
    assert other_wh == []
    assert len(put_log) == 2
    assert wh_stocks[1004] == 7
    assert wh_stocks[1005] == 42
    assert report.multi_sku_merged_count == 1
    assert report.wb_only_untouched_count == 1
    assert report.unknown_barcodes_count == 1
    assert report.shortage_warnings_count == 1
    cats = {f.category for f in report.failed_items}
    assert {"csv_invalid", "multi_sku_corrupted", "order_shortage", "unknown_barcode"} <= cats

    assert report_skip.status == "skipped_unchanged"

    assert report_new_order.status == "success"
    assert put_log[1] == (284463, {1002: 9})  # 10 - 1 new order!


def test_stale_file_never_writes_to_wb_and_alerts(make_settings: Callable[..., Settings]) -> None:
    settings = make_settings(alert_webhook_url="https://hooks.test.local/alert")
    csv_path = write_csv(settings.stocks_csv_path, ["баркод;остаток", "2000000000001;5"])
    old_ts = time.time() - 7200
    os.utime(csv_path, (old_ts, old_ts))

    wb_requests = {"count": 0}
    alerts_sent: list[dict] = []

    def wb_handler(_req: httpx.Request) -> httpx.Response:
        wb_requests["count"] += 1
        return httpx.Response(500)

    def alert_handler(req: httpx.Request) -> httpx.Response:
        alerts_sent.append(json.loads(req.content.decode("utf-8")))
        return httpx.Response(200, json={"ok": True})

    store = StateStore(settings.db_path)
    api_logger = ApiExchangeLogger(settings.log_dir, secret_token=settings.wb_api_token)
    with httpx.Client(transport=httpx.MockTransport(wb_handler)) as wb_hc, httpx.Client(
        transport=httpx.MockTransport(alert_handler)
    ) as alert_hc:
        wb = WBClient(settings, api_logger, client=wb_hc, sleep_fn=lambda _: None)
        notifier = AlertNotifier(settings, cooldown_sec=900, client=alert_hc)
        engine = SyncEngine(settings, wb, store, notifier)

        r1 = engine.run_once(trigger="scheduled")
        r2 = engine.run_once(trigger="scheduled")  # Same outage within cooldown -> deduplicated alert

    api_logger.close()

    assert r1.status == "halted_stale"
    assert r2.status == "halted_stale"
    assert wb_requests["count"] == 0
    assert len(alerts_sent) == 1
    assert "halted_stale" in alerts_sent[0]["status"]


def test_confirmation_guardrail_pauses_then_applies_on_confirm(
    make_settings: Callable[..., Settings],
) -> None:
    settings = make_settings(min_baseline_rows_for_guard=3, max_row_drop_ratio=0.5, max_mass_zero_ratio=0.5)
    write_csv(
        settings.stocks_csv_path,
        [
            "баркод;остаток",
            "2000000000001;10",
            "2000000000002;10",
            "2000000000003;10",
            "2000000000004;10",
        ],
    )
    cards = [
        {
            "nmID": i,
            "vendorCode": f"TS-{i}",
            "title": "Item",
            "sizes": [{"chrtID": 1000 + i, "techSize": "M", "skus": [f"200000000000{i}"]}],
        }
        for i in range(1, 5)
    ]
    wh_stocks = {1001: 5, 1002: 5, 1003: 5, 1004: 5}
    put_log: list[tuple[int, dict[int, int]]] = []
    transport = _build_mock_wb(cards=cards, wh_stocks=wh_stocks, put_log=put_log)

    store = StateStore(settings.db_path)
    api_logger = ApiExchangeLogger(settings.log_dir, secret_token=settings.wb_api_token)
    with httpx.Client(transport=transport) as hc:
        wb = WBClient(settings, api_logger, client=hc, sleep_fn=lambda _: None)
        engine = SyncEngine(settings, wb, store, AlertNotifier(settings))

        r_ok = engine.run_once(trigger="initial")
        assert r_ok.status == "success"
        assert len(put_log) == 1

        # Sudden truncation (only 1 of 4 rows remains) + dropping that item to 0
        write_csv(settings.stocks_csv_path, ["баркод;остаток", "2000000000001;0"])
        r_halt = engine.run_once(trigger="scheduled")
        assert r_halt.status == "halted_confirmation"
        assert r_halt.confirmation_required is True
        assert len(put_log) == 1  # ZERO PUTs sent!

        # Operator confirms
        r_conf = engine.run_once(trigger="ui_confirm", force=True, confirm=True)
        assert r_conf.status == "success"
        assert len(put_log) == 2
        assert put_log[1] == (284463, {1001: 0})

    api_logger.close()


def test_dry_run_missing_file_and_auth_halt(make_settings: Callable[..., Settings]) -> None:
    # 1. Missing token -> halted_auth with zero HTTP calls
    s_no_token = make_settings(wb_api_token="")
    store = StateStore(s_no_token.db_path)
    api_logger = ApiExchangeLogger(s_no_token.log_dir)
    calls = {"n": 0}

    def count_handler(_req: httpx.Request) -> httpx.Response:
        calls["n"] += 1
        return httpx.Response(500)

    with httpx.Client(transport=httpx.MockTransport(count_handler)) as hc:
        wb = WBClient(s_no_token, api_logger, client=hc, sleep_fn=lambda _: None)
        engine = SyncEngine(s_no_token, wb, store, AlertNotifier(s_no_token))
        assert engine.run_once().status == "halted_auth"
        assert calls["n"] == 0

    # 2. Missing CSV -> halted_missing with zero HTTP calls
    s_missing = make_settings()
    engine2 = SyncEngine(s_missing, WBClient(s_missing, api_logger, client=hc), StateStore(s_missing.db_path))
    assert engine2.run_once().status == "halted_missing"
    assert calls["n"] == 0

    # 3. dry_run=True computes diff cleanly and performs ZERO PUTs
    s_dry = make_settings(min_baseline_rows_for_guard=50)
    write_csv(s_dry.stocks_csv_path, ["баркод;остаток", "2000000000001;12"])
    put_log: list[tuple[int, dict[int, int]]] = []
    wh_stocks = {1001: 3}
    transport = _build_mock_wb(cards=_sample_cards(), wh_stocks=wh_stocks, put_log=put_log)
    with httpx.Client(transport=transport) as hc2:
        wb2 = WBClient(s_dry, api_logger, client=hc2, sleep_fn=lambda _: None)
        engine3 = SyncEngine(s_dry, wb2, StateStore(s_dry.db_path))
        r_dry = engine3.run_once(trigger="cli_dry_run", dry_run=True)

    api_logger.close()
    assert r_dry.status == "dry_run"
    assert r_dry.updated_count == 1
    assert put_log == []
    assert wh_stocks[1001] == 3
