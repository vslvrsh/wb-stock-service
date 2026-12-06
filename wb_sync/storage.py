from __future__ import annotations

import contextlib
import json
import sqlite3
from pathlib import Path
from typing import Any, Iterator

from wb_sync.models import SyncRunReport

COMMITTED_STATUSES = ("success", "partial")


class StateStore:
    """SQLite persistence for sync run history, audit summaries, and problem items."""

    def __init__(self, db_path: Path) -> None:
        self.db_path = Path(db_path)
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self._init_schema()

    @contextlib.contextmanager
    def _connect(self) -> Iterator[sqlite3.Connection]:
        conn = sqlite3.connect(self.db_path, timeout=15.0)
        conn.row_factory = sqlite3.Row
        try:
            yield conn
            conn.commit()
        except Exception:
            conn.rollback()
            raise
        finally:
            conn.close()

    def _init_schema(self) -> None:
        with self._connect() as conn:
            conn.execute("PRAGMA journal_mode=WAL")
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS sync_runs (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    started_at TEXT NOT NULL,
                    finished_at TEXT NOT NULL,
                    duration_ms INTEGER NOT NULL,
                    status TEXT NOT NULL,
                    trigger TEXT NOT NULL,
                    warehouse_id INTEGER,
                    warehouse_name TEXT NOT NULL DEFAULT '',
                    file_hash TEXT NOT NULL DEFAULT '',
                    reserved_signature TEXT NOT NULL DEFAULT '',
                    valid_csv_barcodes INTEGER NOT NULL DEFAULT 0,
                    updated_count INTEGER NOT NULL DEFAULT 0,
                    api_failed_count INTEGER NOT NULL DEFAULT 0,
                    confirmation_required INTEGER NOT NULL DEFAULT 0,
                    alert_message TEXT NOT NULL DEFAULT '',
                    summary_json TEXT NOT NULL,
                    updated_items_json TEXT NOT NULL,
                    failed_items_json TEXT NOT NULL,
                    warnings_json TEXT NOT NULL
                )
                """
            )
            conn.execute(
                "CREATE INDEX IF NOT EXISTS idx_sync_runs_status_id ON sync_runs(status, id DESC)"
            )

    def save_run(self, report: SyncRunReport, *, reserved_signature: str = "") -> int:
        summary = report.to_summary_dict()
        updated_json = json.dumps([item.to_dict() for item in report.updated_items], ensure_ascii=False)
        failed_json = json.dumps([item.to_dict() for item in report.failed_items], ensure_ascii=False)
        warnings_json = json.dumps(report.warnings, ensure_ascii=False)

        with self._connect() as conn:
            cur = conn.execute(
                """
                INSERT INTO sync_runs (
                    started_at, finished_at, duration_ms, status, trigger,
                    warehouse_id, warehouse_name, file_hash, reserved_signature,
                    valid_csv_barcodes, updated_count, api_failed_count,
                    confirmation_required, alert_message, summary_json,
                    updated_items_json, failed_items_json, warnings_json
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    report.started_at,
                    report.finished_at,
                    report.duration_ms,
                    report.status,
                    report.trigger,
                    report.warehouse_id,
                    report.warehouse_name,
                    report.file_hash,
                    reserved_signature,
                    report.valid_csv_barcodes,
                    report.updated_count,
                    report.api_failed_count,
                    1 if report.confirmation_required else 0,
                    report.alert_message,
                    json.dumps(summary, ensure_ascii=False),
                    updated_json,
                    failed_json,
                    warnings_json,
                ),
            )
            run_id = int(cur.lastrowid)
            report.run_id = run_id
            summary["run_id"] = run_id
            conn.execute(
                "UPDATE sync_runs SET summary_json = ? WHERE id = ?",
                (json.dumps(summary, ensure_ascii=False), run_id),
            )
            # Keep DB compact: prune runs older than latest 200
            conn.execute(
                "DELETE FROM sync_runs WHERE id NOT IN (SELECT id FROM sync_runs ORDER BY id DESC LIMIT 200)"
            )
        return run_id

    @staticmethod
    def _row_to_detail(row: sqlite3.Row) -> dict[str, Any]:
        summary = json.loads(row["summary_json"])
        summary["run_id"] = row["id"]
        return {
            **summary,
            "reserved_signature": row["reserved_signature"],
            "updated_items": json.loads(row["updated_items_json"]),
            "failed_items": json.loads(row["failed_items_json"]),
            "warnings": json.loads(row["warnings_json"]),
        }

    def get_latest_run(self) -> dict[str, Any] | None:
        with self._connect() as conn:
            row = conn.execute(
                "SELECT * FROM sync_runs ORDER BY id DESC LIMIT 1"
            ).fetchone()
            return self._row_to_detail(row) if row else None

    def get_latest_committed_run(self) -> dict[str, Any] | None:
        placeholders = ",".join("?" for _ in COMMITTED_STATUSES)
        with self._connect() as conn:
            row = conn.execute(
                f"SELECT * FROM sync_runs WHERE status IN ({placeholders}) ORDER BY id DESC LIMIT 1",
                COMMITTED_STATUSES,
            ).fetchone()
            return self._row_to_detail(row) if row else None

    def get_latest_healthy_baseline(self) -> dict[str, Any] | None:
        statuses = ("success", "partial", "skipped_unchanged")
        placeholders = ",".join("?" for _ in statuses)
        with self._connect() as conn:
            row = conn.execute(
                f"""
                SELECT * FROM sync_runs
                WHERE status IN ({placeholders}) AND valid_csv_barcodes > 0
                ORDER BY id DESC LIMIT 1
                """,
                statuses,
            ).fetchone()
            return self._row_to_detail(row) if row else None

    def list_runs(self, limit: int = 30) -> list[dict[str, Any]]:
        with self._connect() as conn:
            rows = conn.execute(
                "SELECT id, summary_json FROM sync_runs ORDER BY id DESC LIMIT ?",
                (limit,),
            ).fetchall()
            out: list[dict[str, Any]] = []
            for row in rows:
                summary = json.loads(row["summary_json"])
                summary["run_id"] = row["id"]
                out.append(summary)
            return out

    def get_run_detail(self, run_id: int) -> dict[str, Any] | None:
        with self._connect() as conn:
            row = conn.execute(
                "SELECT * FROM sync_runs WHERE id = ?",
                (run_id,),
            ).fetchone()
            return self._row_to_detail(row) if row else None
