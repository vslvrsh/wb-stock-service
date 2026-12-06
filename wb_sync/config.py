from __future__ import annotations

from pathlib import Path
from typing import Optional

from pydantic import Field, field_validator
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    """Runtime configuration loaded from environment variables / .env file."""

    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
    )

    # Wildberries API credentials & endpoints (never hardcoded!)
    wb_api_token: str = Field(default="", description="WB Seller API JWT token")
    wb_content_api_url: str = Field(default="https://content-api.essentq.ru")
    wb_marketplace_api_url: str = Field(default="https://marketplace-api.essentq.ru")
    wb_common_api_url: str = Field(default="https://common-api.essentq.ru")

    # Target FBS warehouse
    wb_warehouse_name: str = Field(default="Основной склад")
    wb_warehouse_id: Optional[int] = Field(default=None)

    # Exchange CSV settings
    stocks_csv_path: Path = Field(default=Path("exchange/stocks.csv"))
    stale_file_seconds: int = Field(default=3600, ge=1)
    file_stability_wait_sec: float = Field(default=0.4, ge=0.0)
    file_stability_attempts: int = Field(default=5, ge=1)

    # Sync & API limits
    sync_interval_sec: int = Field(default=60, ge=5)
    file_watch_poll_sec: int = Field(default=5, ge=1)
    reserve_unshipped_orders: bool = Field(default=True)
    wb_batch_size: int = Field(default=1000, ge=1, le=1000)
    wb_marketplace_min_interval_sec: float = Field(default=1.1, ge=0.0)
    wb_content_min_interval_sec: float = Field(default=0.35, ge=0.0)
    wb_max_retries: int = Field(default=4, ge=1)
    wb_request_timeout_sec: float = Field(default=20.0, ge=1.0)
    cards_cache_ttl_sec: int = Field(default=300, ge=0)

    # Safety guardrails (pause for human confirmation on catastrophic anomalies)
    max_row_drop_ratio: float = Field(default=0.5, ge=0.0, le=1.0)
    max_mass_zero_ratio: float = Field(default=0.5, ge=0.0, le=1.0)
    min_baseline_rows_for_guard: int = Field(default=100, ge=1)

    # Web UI, storage & rotating logs
    host: str = Field(default="0.0.0.0")
    port: int = Field(default=8000, ge=1, le=65535)
    db_path: Path = Field(default=Path("data/state.db"))
    log_dir: Path = Field(default=Path("logs"))
    log_max_bytes: int = Field(default=10 * 1024 * 1024, ge=1024)
    log_backup_count: int = Field(default=5, ge=1)

    # Optional external alerts
    alert_webhook_url: str = Field(default="")
    alert_telegram_bot_token: str = Field(default="")
    alert_telegram_chat_id: str = Field(default="")

    @field_validator("wb_warehouse_id", mode="before")
    @classmethod
    def _empty_str_to_none(cls, value: object) -> object:
        if value == "" or value is None:
            return None
        return value

    @field_validator(
        "wb_content_api_url",
        "wb_marketplace_api_url",
        "wb_common_api_url",
        mode="after",
    )
    @classmethod
    def _strip_trailing_slash(cls, value: str) -> str:
        return value.rstrip("/")
