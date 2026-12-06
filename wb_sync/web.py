from __future__ import annotations

import inspect
import time
from contextlib import asynccontextmanager
from dataclasses import dataclass
from pathlib import Path
from typing import Any, AsyncIterator

from fastapi import FastAPI, HTTPException, Query
from fastapi.responses import FileResponse, JSONResponse
from pydantic import BaseModel

from wb_sync.alerts import AlertNotifier
from wb_sync.config import Settings
from wb_sync.engine import SyncEngine
from wb_sync.logging_setup import ApiExchangeLogger
from wb_sync.scheduler import SyncBusyError, SyncScheduler
from wb_sync.storage import StateStore
from wb_sync.wb_client import WBClient

STATIC_DIR = Path(__file__).resolve().parent / "static"
CRITICAL_HALT_STATUSES = {
    "halted_stale",
    "halted_missing",
    "halted_confirmation",
    "halted_auth",
    "error",
}


class ManualSyncRequest(BaseModel):
    dry_run: bool = False
    force: bool = True
    ignore_stale: bool = False


@dataclass
class AppRuntime:
    settings: Settings
    store: StateStore
    api_logger: ApiExchangeLogger
    client: WBClient | None
    engine: SyncEngine
    scheduler: SyncScheduler
    start_scheduler: bool = True


def _live_file_info(settings: Settings) -> dict[str, Any]:
    csv_path = Path(settings.stocks_csv_path)
    if not csv_path.exists() or not csv_path.is_file():
        return {
            "path": str(csv_path),
            "exists": False,
            "size_bytes": 0,
            "age_seconds": None,
            "is_stale": True,
        }
    st = csv_path.stat()
    age = max(0.0, time.time() - st.st_mtime)
    return {
        "path": str(csv_path),
        "exists": True,
        "size_bytes": st.st_size,
        "age_seconds": round(age, 1),
        "is_stale": age > settings.stale_file_seconds,
    }


def create_app(
    settings: Settings | None = None,
    *,
    start_scheduler: bool = True,
    store: StateStore | None = None,
    api_logger: ApiExchangeLogger | None = None,
    client: WBClient | None = None,
    engine: SyncEngine | None = None,
) -> FastAPI:
    cfg = settings or Settings()
    state_store = store or StateStore(cfg.db_path)
    exchange_logger = api_logger or ApiExchangeLogger(
        cfg.log_dir,
        max_bytes=cfg.log_max_bytes,
        backup_count=cfg.log_backup_count,
        secret_token=cfg.wb_api_token,
    )
    owns_client = client is None and engine is None
    wb_client = client if client is not None else (WBClient(cfg, exchange_logger) if engine is None else None)
    alerts = AlertNotifier(cfg)
    sync_engine = engine or SyncEngine(cfg, wb_client, state_store, alerts)  # type: ignore[arg-type]
    scheduler = SyncScheduler(cfg, sync_engine)

    runtime = AppRuntime(
        settings=cfg,
        store=state_store,
        api_logger=exchange_logger,
        client=wb_client if owns_client else None,
        engine=sync_engine,
        scheduler=scheduler,
        start_scheduler=start_scheduler,
    )

    @asynccontextmanager
    async def lifespan(_app: FastAPI) -> AsyncIterator[None]:
        if runtime.start_scheduler:
            runtime.scheduler.start(run_immediately=True)
        try:
            yield
        finally:
            if runtime.start_scheduler:
                runtime.scheduler.stop(timeout=10.0)
            if runtime.client is not None:
                runtime.client.close()
            if api_logger is None:
                runtime.api_logger.close()

    app_kwargs: dict[str, Any] = {
        "title": "WB FBS Stock Sync Service",
        "version": "1.0.0",
        "lifespan": lifespan,
    }
    # FastAPI >=0.165 native telemetry breaks under older global opentelemetry-api installs
    if "telemetry" in inspect.signature(FastAPI.__init__).parameters:
        app_kwargs["telemetry"] = {"tracing": False, "metrics": False, "logs": False}

    app = FastAPI(**app_kwargs)
    app.state.runtime = runtime

    @app.get("/", include_in_schema=False)
    def dashboard() -> FileResponse:
        return FileResponse(STATIC_DIR / "index.html")

    @app.get("/health")
    def health() -> JSONResponse:
        latest = runtime.store.get_latest_run()
        live_file = _live_file_info(runtime.settings)

        if not runtime.settings.wb_api_token.strip():
            return JSONResponse(
                status_code=503,
                content={
                    "healthy": False,
                    "status": "halted_auth",
                    "alert_message": "Не задан WB_API_TOKEN",
                    "live_file": live_file,
                },
            )

        if latest is None:
            return JSONResponse(
                status_code=200 if live_file["exists"] else 503,
                content={
                    "healthy": bool(live_file["exists"]),
                    "status": "starting" if live_file["exists"] else "halted_missing",
                    "alert_message": "" if live_file["exists"] else f"Файл {live_file['path']} не найден",
                    "live_file": live_file,
                },
            )

        status_val = latest.get("status", "unknown")
        healthy = status_val not in CRITICAL_HALT_STATUSES
        # Also reflect immediate missing/stale file on live disk if scheduler hasn't run yet
        if healthy and (not live_file["exists"] or live_file["is_stale"]) and runtime.start_scheduler:
            healthy = False
            status_val = "halted_missing" if not live_file["exists"] else "halted_stale"

        return JSONResponse(
            status_code=200 if healthy else 503,
            content={
                "healthy": healthy,
                "status": status_val,
                "run_id": latest.get("run_id"),
                "warehouse_name": latest.get("warehouse_name") or runtime.settings.wb_warehouse_name,
                "alert_message": latest.get("alert_message", ""),
                "confirmation_required": bool(latest.get("confirmation_required", False)),
                "live_file": live_file,
            },
        )

    @app.get("/api/status")
    def get_status() -> dict[str, Any]:
        latest = runtime.store.get_latest_run()
        return {
            "service": {
                "is_syncing": runtime.scheduler.is_syncing,
                "scheduler_running": runtime.scheduler.is_running,
                "scheduler_enabled": runtime.start_scheduler,
                "warehouse_name": runtime.settings.wb_warehouse_name,
                "warehouse_id": runtime.settings.wb_warehouse_id,
                "sync_interval_sec": runtime.settings.sync_interval_sec,
                "file_watch_poll_sec": runtime.settings.file_watch_poll_sec,
                "stale_file_seconds": runtime.settings.stale_file_seconds,
                "reserve_unshipped_orders": runtime.settings.reserve_unshipped_orders,
                "token_configured": bool(runtime.settings.wb_api_token.strip()),
                "alerts_configured": alerts.is_configured(),
            },
            "live_file": _live_file_info(runtime.settings),
            "latest_run": latest,
        }

    @app.get("/api/runs")
    def list_runs(limit: int = Query(default=30, ge=1, le=200)) -> dict[str, Any]:
        return {"runs": runtime.store.list_runs(limit=limit)}

    @app.get("/api/runs/{run_id}")
    def get_run(run_id: int) -> dict[str, Any]:
        detail = runtime.store.get_run_detail(run_id)
        if detail is None:
            raise HTTPException(status_code=404, detail=f"Прогон #{run_id} не найден")
        return detail

    @app.post("/api/sync")
    def trigger_sync(req: ManualSyncRequest | None = None) -> dict[str, Any]:
        body = req or ManualSyncRequest()
        try:
            report = runtime.scheduler.run_now(
                trigger="ui_dry_run" if body.dry_run else "ui_manual",
                dry_run=body.dry_run,
                force=body.force,
                confirm=False,
                ignore_stale=body.ignore_stale,
                non_blocking=True,
            )
        except SyncBusyError as exc:
            raise HTTPException(status_code=409, detail=str(exc)) from exc
        detail = runtime.store.get_run_detail(report.run_id) if report.run_id else report.to_summary_dict()
        return {"run": detail}

    @app.post("/api/confirm")
    def confirm_guarded_sync() -> dict[str, Any]:
        latest = runtime.store.get_latest_run()
        if not latest or not latest.get("confirmation_required"):
            raise HTTPException(
                status_code=400,
                detail="Нет активной паузы, требующей подтверждения",
            )
        try:
            report = runtime.scheduler.run_now(
                trigger="ui_confirm",
                dry_run=False,
                force=True,
                confirm=True,
                ignore_stale=False,
                non_blocking=True,
            )
        except SyncBusyError as exc:
            raise HTTPException(status_code=409, detail=str(exc)) from exc
        detail = runtime.store.get_run_detail(report.run_id) if report.run_id else report.to_summary_dict()
        return {"run": detail}

    @app.get("/api/logs")
    def get_logs(limit: int = Query(default=50, ge=1, le=200)) -> dict[str, Any]:
        records = runtime.api_logger.read_recent(limit=limit)
        return {"logs": records}

    return app
