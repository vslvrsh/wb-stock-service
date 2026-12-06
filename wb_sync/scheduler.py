from __future__ import annotations

import logging
import threading
import time
from pathlib import Path
from typing import Callable

from wb_sync.config import Settings
from wb_sync.engine import SyncEngine
from wb_sync.models import SyncRunReport

logger = logging.getLogger("wb_sync.scheduler")


class SyncBusyError(Exception):
    """Raised when a manual sync is requested while another run is active."""


class SyncScheduler:
    """Thread-safe background file watcher + periodic timer driving SyncEngine."""

    def __init__(
        self,
        settings: Settings,
        engine: SyncEngine,
        *,
        monotonic_fn: Callable[[], float] = time.monotonic,
    ) -> None:
        self.settings = settings
        self.engine = engine
        self._monotonic = monotonic_fn
        self._run_lock = threading.Lock()
        self._state_lock = threading.Lock()
        self._stop_event = threading.Event()
        self._thread: threading.Thread | None = None
        self._is_syncing = False
        self._last_file_sig: tuple[bool, int, int] | None = None
        self._last_run_mono: float = 0.0

    @property
    def is_syncing(self) -> bool:
        with self._state_lock:
            return self._is_syncing

    @property
    def is_running(self) -> bool:
        return self._thread is not None and self._thread.is_alive()

    def _file_signature(self) -> tuple[bool, int, int]:
        path = Path(self.settings.stocks_csv_path)
        try:
            st = path.stat()
            return (True, st.st_mtime_ns, st.st_size)
        except OSError:
            return (False, 0, 0)

    def _execute_locked(
        self,
        *,
        trigger: str,
        dry_run: bool = False,
        force: bool = False,
        confirm: bool = False,
        ignore_stale: bool = False,
    ) -> SyncRunReport:
        with self._state_lock:
            self._is_syncing = True
        try:
            report = self.engine.run_once(
                trigger=trigger,
                dry_run=dry_run,
                force=force,
                confirm=confirm,
                ignore_stale=ignore_stale,
            )
            self._last_run_mono = self._monotonic()
            self._last_file_sig = self._file_signature()
            return report
        finally:
            with self._state_lock:
                self._is_syncing = False

    def run_now(
        self,
        *,
        trigger: str = "manual",
        dry_run: bool = False,
        force: bool = False,
        confirm: bool = False,
        ignore_stale: bool = False,
        non_blocking: bool = False,
    ) -> SyncRunReport:
        acquired = self._run_lock.acquire(blocking=not non_blocking)
        if not acquired:
            raise SyncBusyError("Синхронизация уже выполняется, дождитесь завершения текущего прохода")
        try:
            return self._execute_locked(
                trigger=trigger,
                dry_run=dry_run,
                force=force,
                confirm=confirm,
                ignore_stale=ignore_stale,
            )
        finally:
            self._run_lock.release()

    def start(self, *, run_immediately: bool = True) -> None:
        if self.is_running:
            return
        self._stop_event.clear()
        self._last_file_sig = self._file_signature()
        self._last_run_mono = 0.0 if run_immediately else self._monotonic()
        self._thread = threading.Thread(
            target=self._loop,
            args=(run_immediately,),
            name="wb-sync-scheduler",
            daemon=True,
        )
        self._thread.start()

    def stop(self, timeout: float = 10.0) -> None:
        self._stop_event.set()
        if self._thread is not None and self._thread.is_alive():
            self._thread.join(timeout=timeout)
        self._thread = None

    def _loop(self, run_immediately: bool) -> None:
        if run_immediately and not self._stop_event.is_set():
            try:
                self.run_now(trigger="startup", force=False)
            except Exception:
                logger.exception("Ошибка стартового прохода планировщика")

        poll_sec = float(self.settings.file_watch_poll_sec)
        interval_sec = float(self.settings.sync_interval_sec)

        while not self._stop_event.wait(poll_sec):
            if self._stop_event.is_set():
                break

            current_sig = self._file_signature()
            now = self._monotonic()
            file_changed = self._last_file_sig is not None and current_sig != self._last_file_sig
            interval_elapsed = (now - self._last_run_mono) >= interval_sec

            if not file_changed and not interval_elapsed:
                continue

            trigger = "file_change" if file_changed else "scheduled"
            try:
                # Non-blocking so we skip cleanly if a manual click is currently in flight
                self.run_now(trigger=trigger, non_blocking=True)
            except SyncBusyError:
                continue
            except Exception:
                logger.exception("Ошибка фонового цикла синхронизации")
