from __future__ import annotations

import logging
import time
from typing import Callable

import httpx

from wb_sync.config import Settings
from wb_sync.logging_setup import scrub_token
from wb_sync.models import SyncRunReport

logger = logging.getLogger("wb_sync.alerts")


class AlertNotifier:
    """Optional Telegram / webhook alert dispatcher with deduplication cooldown."""

    def __init__(
        self,
        settings: Settings,
        *,
        cooldown_sec: float = 900.0,
        client: httpx.Client | None = None,
        monotonic_fn: Callable[[], float] = time.monotonic,
    ) -> None:
        self.settings = settings
        self.cooldown_sec = cooldown_sec
        self._client = client
        self._monotonic = monotonic_fn
        self._active_alert_key: str | None = None
        self._last_sent_at: float = 0.0

    def is_configured(self) -> bool:
        has_webhook = bool(self.settings.alert_webhook_url.strip())
        has_tg = bool(
            self.settings.alert_telegram_bot_token.strip()
            and self.settings.alert_telegram_chat_id.strip()
        )
        return has_webhook or has_tg

    def _scrub(self, text: str) -> str:
        cleaned = scrub_token(text, self.settings.wb_api_token.strip())
        return scrub_token(cleaned, self.settings.alert_telegram_bot_token.strip())

    def notify_if_needed(self, report: SyncRunReport) -> bool:
        """Send alert when run halted/failed, or recovery notice when outage ends."""
        critical_statuses = {
            "halted_stale",
            "halted_missing",
            "halted_confirmation",
            "halted_auth",
            "error",
        }
        if report.status in critical_statuses:
            alert_key = f"{report.status}:{report.alert_message[:120]}"
            now = self._monotonic()
            if (
                self._active_alert_key == alert_key
                and (now - self._last_sent_at) < self.cooldown_sec
            ):
                return False
            self._active_alert_key = alert_key
            self._last_sent_at = now
            title = f"[WB Stock Sync] Аварийная пауза: {report.status}"
            body = (
                f"{title}\n"
                f"Склад: {report.warehouse_name or self.settings.wb_warehouse_name}\n"
                f"Причина: {report.alert_message}\n"
                f"Файл: {report.file_path or self.settings.stocks_csv_path}"
            )
            return self._dispatch(title=title, body=body, report=report)

        if report.status in {"success", "skipped_unchanged"} and self._active_alert_key is not None:
            self._active_alert_key = None
            self._last_sent_at = 0.0
            title = "[WB Stock Sync] Работа восстановлена"
            body = (
                f"{title}\n"
                f"Статус: {report.status}, обновлено на WB: {report.updated_count}"
            )
            return self._dispatch(title=title, body=body, report=report)

        return False

    def _dispatch(self, *, title: str, body: str, report: SyncRunReport) -> bool:
        if not self.is_configured():
            return False

        safe_body = self._scrub(body)
        sent = False
        own_client = self._client is None
        client = self._client or httpx.Client(timeout=10.0)
        try:
            webhook_url = self.settings.alert_webhook_url.strip()
            if webhook_url:
                try:
                    client.post(
                        webhook_url,
                        json={
                            "title": self._scrub(title),
                            "message": safe_body,
                            "status": report.status,
                            "run_id": report.run_id,
                            "warehouse": report.warehouse_name,
                        },
                    )
                    sent = True
                except httpx.RequestError as exc:
                    logger.warning("Не удалось отправить webhook-алерт: %s", self._scrub(str(exc)))

            tg_token = self.settings.alert_telegram_bot_token.strip()
            tg_chat = self.settings.alert_telegram_chat_id.strip()
            if tg_token and tg_chat:
                try:
                    client.post(
                        f"https://api.telegram.org/bot{tg_token}/sendMessage",
                        json={"chat_id": tg_chat, "text": safe_body},
                    )
                    sent = True
                except httpx.RequestError as exc:
                    logger.warning("Не удалось отправить Telegram-алерт: %s", self._scrub(str(exc)))
        finally:
            if own_client:
                client.close()
        return sent
