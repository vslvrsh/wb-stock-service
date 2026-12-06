from __future__ import annotations

import os
import time
from typing import Callable

import httpx
from fastapi.testclient import TestClient

from wb_sync.alerts import AlertNotifier
from wb_sync.config import Settings
from wb_sync.engine import SyncEngine
from wb_sync.logging_setup import REDACTED, ApiExchangeLogger
from wb_sync.storage import StateStore
from wb_sync.wb_client import WBClient
from wb_sync.web import create_app
from tests.conftest import TEST_TOKEN, write_csv
from tests.test_engine import _build_mock_wb


def test_web_dashboard_health_sync_confirm_and_masked_logs(
    make_settings: Callable[..., Settings],
) -> None:
    settings = make_settings(min_baseline_rows_for_guard=2, max_mass_zero_ratio=0.5)
    write_csv(
        settings.stocks_csv_path,
        ["баркод;остаток", "2000000000001;5", "2000000000002;8"],
    )
    cards = [
        {
            "nmID": 1,
            "vendorCode": "TS-1",
            "title": "One",
            "sizes": [{"chrtID": 1001, "techSize": "M", "skus": ["2000000000001"]}],
        },
        {
            "nmID": 2,
            "vendorCode": "TS-2",
            "title": "Two",
            "sizes": [{"chrtID": 1002, "techSize": "L", "skus": ["2000000000002"]}],
        },
    ]
    wh_stocks = {1001: 1, 1002: 2}
    transport = _build_mock_wb(cards=cards, wh_stocks=wh_stocks)
    store = StateStore(settings.db_path)
    api_logger = ApiExchangeLogger(settings.log_dir, secret_token=settings.wb_api_token)

    with httpx.Client(transport=transport) as hc:
        wb = WBClient(settings, api_logger, client=hc, sleep_fn=lambda _: None)
        engine = SyncEngine(settings, wb, store, AlertNotifier(settings))
        app = create_app(
            settings,
            start_scheduler=False,
            store=store,
            api_logger=api_logger,
            client=wb,
            engine=engine,
        )

        with TestClient(app) as tc:
            # 1. Dashboard renders offline Russian HTML
            home = tc.get("/")
            assert home.status_code == 200
            assert "WB FBS Stock Sync" in home.text
            assert "Синхронизировать" in home.text

            # 2. Manual sync succeeds and updates stocks
            sync_resp = tc.post("/api/sync", json={"dry_run": False, "force": True})
            assert sync_resp.status_code == 200
            run_data = sync_resp.json()["run"]
            assert run_data["status"] == "success"
            assert run_data["updated_count"] == 2

            health_ok = tc.get("/health")
            assert health_ok.status_code == 200
            assert health_ok.json()["healthy"] is True

            # 3. Trigger mass zeroing guardrail -> halted_confirmation + /health 503
            write_csv(
                settings.stocks_csv_path,
                ["баркод;остаток", "2000000000001;0", "2000000000002;0"],
            )
            halt_resp = tc.post("/api/sync", json={"dry_run": False, "force": True})
            assert halt_resp.status_code == 200
            assert halt_resp.json()["run"]["status"] == "halted_confirmation"

            health_halt = tc.get("/health")
            assert health_halt.status_code == 503
            assert health_halt.json()["confirmation_required"] is True

            # 4. Operator confirms via POST /api/confirm -> applies & /health turns 200
            conf_resp = tc.post("/api/confirm")
            assert conf_resp.status_code == 200
            assert conf_resp.json()["run"]["status"] == "success"
            assert wh_stocks == {1001: 0, 1002: 0}
            assert tc.get("/health").status_code == 200

            # 5. Stale file triggers halted_stale & /health 503
            old_ts = time.time() - 7200
            os.utime(settings.stocks_csv_path, (old_ts, old_ts))
            stale_resp = tc.post("/api/sync", json={"dry_run": False, "force": True})
            assert stale_resp.json()["run"]["status"] == "halted_stale"
            assert tc.get("/health").status_code == 503

            # 6. History, detail, 404, and masked API logs
            runs = tc.get("/api/runs").json()["runs"]
            assert len(runs) == 4
            assert tc.get(f"/api/runs/{runs[0]['run_id']}").status_code == 200
            assert tc.get("/api/runs/999999").status_code == 404

            logs_resp = tc.get("/api/logs?limit=20")
            assert logs_resp.status_code == 200
            assert TEST_TOKEN not in logs_resp.text
            assert REDACTED in logs_resp.text

    api_logger.close()


def test_web_app_lifespan_scheduler_runs_initial_sync(
    make_settings: Callable[..., Settings],
) -> None:
    settings = make_settings(sync_interval_sec=60, file_watch_poll_sec=1, min_baseline_rows_for_guard=50)
    write_csv(settings.stocks_csv_path, ["баркод;остаток", "2000000000001;9"])
    cards = [
        {
            "nmID": 1,
            "vendorCode": "TS-1",
            "title": "One",
            "sizes": [{"chrtID": 1001, "techSize": "M", "skus": ["2000000000001"]}],
        }
    ]
    wh_stocks = {1001: 2}
    transport = _build_mock_wb(cards=cards, wh_stocks=wh_stocks)
    store = StateStore(settings.db_path)
    api_logger = ApiExchangeLogger(settings.log_dir, secret_token=settings.wb_api_token)

    with httpx.Client(transport=transport) as hc:
        wb = WBClient(settings, api_logger, client=hc, sleep_fn=lambda _: None)
        engine = SyncEngine(settings, wb, store, AlertNotifier(settings))
        app = create_app(
            settings,
            start_scheduler=True,
            store=store,
            api_logger=api_logger,
            client=wb,
            engine=engine,
        )
        with TestClient(app) as tc:
            deadline = time.time() + 5.0
            latest = None
            while time.time() < deadline:
                latest = tc.get("/api/status").json()["latest_run"]
                if latest is not None:
                    break
                time.sleep(0.05)

            assert latest is not None
            assert latest["status"] == "success"
            assert wh_stocks[1001] == 9
            assert tc.get("/health").status_code == 200

    api_logger.close()
