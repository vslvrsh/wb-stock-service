from __future__ import annotations

import argparse
import sys
from pathlib import Path

import uvicorn

from wb_sync.alerts import AlertNotifier
from wb_sync.config import Settings
from wb_sync.engine import SyncEngine
from wb_sync.logging_setup import ApiExchangeLogger, setup_app_logging
from wb_sync.models import SyncRunReport
from wb_sync.storage import StateStore
from wb_sync.wb_client import WBClient
from wb_sync.web import CRITICAL_HALT_STATUSES, create_app


def _print_once_summary(report: SyncRunReport) -> None:
    print("=" * 64)
    print(f"WB FBS Stock Sync | Статус: {report.status} | Триггер: {report.trigger}")
    if report.warehouse_name:
        print(f"Склад: {report.warehouse_name} (ID={report.warehouse_id or '?'})")
    if report.file_path:
        print(f"Файл: {report.file_path} (возраст: {report.file_age_seconds or 0:.0f}с)")
    print(
        f"CSV строк: {report.total_csv_rows} | валидных: {report.valid_csv_barcodes} | "
        f"склеено multi-SKU: {report.multi_sku_merged_count}"
    )
    print(
        f"Неотгруженных заказов (new+confirm): {report.unshipped_orders_count} "
        f"(SKU: {report.unshipped_orders_chrt_count}, дефицит: {report.shortage_warnings_count})"
    )
    print(
        f"WB: обновлено={report.updated_count}, без изм.={report.unchanged_count}, "
        f"не тронуто WB-only={report.wb_only_untouched_count}"
    )
    print(
        f"Проблемы: битый CSV={report.csv_bad_rows_count}, нет в WB={report.unknown_barcodes_count}, "
        f"ошибки API={report.api_failed_count}"
    )
    print(f"Время: {report.duration_ms} мс | HTTP-запросов: {report.api_requests_count} | Run ID: #{report.run_id}")
    if report.alert_message:
        print(f"АЛЕРТ: {report.alert_message}")
    if report.confirmation_required:
        print("ПОДТВЕРЖДЕНИЕ: запустите `python run.py --once --confirm` или нажмите кнопку в веб-интерфейсе.")
    print("=" * 64)


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Сервис синхронизации FBS-остатков Wildberries из stocks.csv"
    )
    parser.add_argument(
        "--once",
        action="store_true",
        help="Выполнить один проход синхронизации и завершиться (для ручного прогона / проверки)",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Только проверка, сопоставление и расчёт диффа без записи (PUT) на WB",
    )
    parser.add_argument(
        "--force",
        action="store_true",
        help="Игнорировать кэш неизменившегося файла и перепроверить все позиции на WB",
    )
    parser.add_argument(
        "--confirm",
        action="store_true",
        help="Подтвердить и применить изменения при сработавшем защитном стоп-кране",
    )
    parser.add_argument(
        "--ignore-stale",
        action="store_true",
        help="Разрешить чтение файла старше STALE_FILE_SECONDS (для отладки или dry-run)",
    )
    parser.add_argument(
        "--csv",
        type=Path,
        default=None,
        help="Переопределить путь к файлу выгрузки stocks.csv для этого запуска",
    )
    parser.add_argument(
        "--ui-only",
        action="store_true",
        help="Запустить только веб-дашборд и просмотр истории/логов без фоновой синхронизации",
    )
    return parser


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)

    settings = Settings()
    if args.csv is not None:
        settings.stocks_csv_path = args.csv

    setup_app_logging(
        settings.log_dir,
        max_bytes=settings.log_max_bytes,
        backup_count=settings.log_backup_count,
    )

    if args.once:
        store = StateStore(settings.db_path)
        api_logger = ApiExchangeLogger(
            settings.log_dir,
            max_bytes=settings.log_max_bytes,
            backup_count=settings.log_backup_count,
            secret_token=settings.wb_api_token,
        )
        alerts = AlertNotifier(settings)
        with WBClient(settings, api_logger) as client:
            engine = SyncEngine(settings, client, store, alerts)
            report = engine.run_once(
                trigger="cli_dry_run" if args.dry_run else "cli_once",
                dry_run=args.dry_run,
                force=True,  # Explicit --once always reconciles against current WB state
                confirm=args.confirm,
                ignore_stale=args.ignore_stale,
            )
        api_logger.close()
        _print_once_summary(report)
        return 1 if report.status in CRITICAL_HALT_STATUSES else 0

    display_host = "127.0.0.1" if settings.host == "0.0.0.0" else settings.host
    mode_label = "UI-only (без фоновой записи)" if args.ui_only else "Демон (CSV watcher + плановый цикл + UI)"
    print(f"Запуск WB FBS Stock Sync [{mode_label}] -> http://{display_host}:{settings.port}")

    app = create_app(settings, start_scheduler=not args.ui_only)
    uvicorn.run(
        app,
        host=settings.host,
        port=settings.port,
        log_level="info",
        access_log=False,
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
