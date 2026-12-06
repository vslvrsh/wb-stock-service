from __future__ import annotations

from pathlib import Path
from typing import Callable

import httpx
import pytest

from wb_sync.config import Settings

TEST_TOKEN = "eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9.TEST_SECRET_DO_NOT_LEAK.sig"


@pytest.fixture
def make_settings(tmp_path: Path) -> Callable[..., Settings]:
    def _factory(**overrides: object) -> Settings:
        defaults: dict[str, object] = {
            "wb_api_token": TEST_TOKEN,
            "wb_content_api_url": "https://content.test.local",
            "wb_marketplace_api_url": "https://marketplace.test.local",
            "wb_common_api_url": "https://common.test.local",
            "wb_warehouse_name": "Основной склад",
            "wb_warehouse_id": None,
            "stocks_csv_path": tmp_path / "exchange" / "stocks.csv",
            "stale_file_seconds": 3600,
            "file_stability_wait_sec": 0.0,
            "file_stability_attempts": 2,
            "sync_interval_sec": 60,
            "file_watch_poll_sec": 5,
            "wb_batch_size": 1000,
            "wb_marketplace_min_interval_sec": 0.0,
            "wb_content_min_interval_sec": 0.0,
            "wb_max_retries": 3,
            "db_path": tmp_path / "data" / "state.db",
            "log_dir": tmp_path / "logs",
            "min_baseline_rows_for_guard": 3,
        }
        defaults.update(overrides)
        return Settings(**defaults)  # type: ignore[arg-type]

    return _factory


def write_csv(path: Path, lines: list[str], *, encoding: str = "utf-8") -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text("\n".join(lines) + "\n", encoding=encoding)
    return path
