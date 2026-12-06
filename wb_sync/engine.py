from __future__ import annotations

import logging
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Callable

from wb_sync.alerts import AlertNotifier
from wb_sync.config import Settings
from wb_sync.csv_reader import (
    CsvFileMissingError,
    CsvFileStaleError,
    CsvFileUnstableError,
    CsvParseResult,
    parse_stocks_csv,
)
from wb_sync.logging_setup import scrub_token
from wb_sync.models import (
    CatalogSnapshot,
    FailedItem,
    StockUpdateItem,
    SyncRunReport,
)
from wb_sync.storage import StateStore
from wb_sync.wb_client import WBAuthError, WBClient, WBClientError, WBWarehouseError

logger = logging.getLogger("wb_sync.engine")


def _iso_utc(ts: float | None = None) -> str:
    dt = datetime.now(timezone.utc) if ts is None else datetime.fromtimestamp(ts, timezone.utc)
    return dt.isoformat()


class SyncEngine:
    """Core orchestrator: validate CSV -> reconcile WB catalog & orders -> diff & push safely."""

    def __init__(
        self,
        settings: Settings,
        client: WBClient,
        store: StateStore,
        alerts: AlertNotifier | None = None,
        *,
        sleep_fn: Callable[[float], None] = time.sleep,
        now_fn: Callable[[], float] = time.time,
    ) -> None:
        self.settings = settings
        self.client = client
        self.store = store
        self.alerts = alerts or AlertNotifier(settings)
        self._sleep = sleep_fn
        self._now = now_fn
        self._catalog_cache: CatalogSnapshot | None = None
        self._checked_unknown_barcodes: set[str] = set()

    def _get_catalog(self, csv_barcodes: set[str], *, force_refresh: bool = False) -> CatalogSnapshot:
        ttl = self.settings.cards_cache_ttl_sec
        now = self._now()
        cache_valid = (
            self._catalog_cache is not None
            and not force_refresh
            and ttl > 0
            and (now - self._catalog_cache.fetched_at) < ttl
        )
        if cache_valid and self._catalog_cache is not None:
            unknown = csv_barcodes - set(self._catalog_cache.sku_to_chrt.keys())
            new_unknown = unknown - self._checked_unknown_barcodes
            if not new_unknown:
                return self._catalog_cache
            logger.info(
                "Обнаружены %d новых неизвестных баркодов в CSV — обновляем кэш карточек WB",
                len(new_unknown),
            )

        snapshot = self.client.get_all_cards()
        self._catalog_cache = snapshot
        self._checked_unknown_barcodes = csv_barcodes - set(snapshot.sku_to_chrt.keys())
        return snapshot

    def _build_csv_issues(self, csv_res: CsvParseResult) -> tuple[list[FailedItem], list[dict]]:
        failed: list[FailedItem] = []
        for issue in csv_res.bad_rows:
            cat = "csv_conflict" if "Конфликт" in issue.reason or "битой строке" in issue.reason else "csv_invalid"
            failed.append(
                FailedItem(
                    category=cat,
                    barcode=issue.barcode,
                    chrt_id=None,
                    raw_value=issue.raw_value,
                    reason=issue.reason,
                    line_number=issue.line_number,
                )
            )
        warnings = [w.to_dict() for w in csv_res.warnings]
        return failed, warnings

    def run_once(
        self,
        *,
        trigger: str = "manual",
        dry_run: bool = False,
        force: bool = False,
        confirm: bool = False,
        ignore_stale: bool = False,
        csv_path: Path | None = None,
    ) -> SyncRunReport:
        start_mono = time.monotonic()
        started_at = _iso_utc(self._now())
        target_csv = Path(csv_path or self.settings.stocks_csv_path)
        self.client.reset_request_counter()

        def finish(report: SyncRunReport, *, reserved_sig: str = "") -> SyncRunReport:
            report.finished_at = _iso_utc(self._now())
            report.duration_ms = max(1, int((time.monotonic() - start_mono) * 1000))
            report.api_requests_count = self.client.requests_count
            report.alert_message = scrub_token(report.alert_message, self.settings.wb_api_token)
            self.store.save_run(report, reserved_signature=reserved_sig)
            self.alerts.notify_if_needed(report)
            return report

        # 1. Require API token up front
        if not self.settings.wb_api_token.strip():
            return finish(
                SyncRunReport(
                    started_at=started_at,
                    finished_at=started_at,
                    duration_ms=1,
                    status="halted_auth",
                    trigger=trigger,
                    warehouse_name=self.settings.wb_warehouse_name,
                    file_path=str(target_csv),
                    alert_message="Токен WB_API_TOKEN не задан. Заполните .env и повторите запуск.",
                )
            )

        # 2. Validate freshness, read stably, parse CSV (NEVER write to WB on stale/missing)
        try:
            csv_res = parse_stocks_csv(
                target_csv,
                stale_file_seconds=self.settings.stale_file_seconds,
                ignore_stale=ignore_stale,
                stability_wait_sec=self.settings.file_stability_wait_sec,
                stability_attempts=self.settings.file_stability_attempts,
                now_ts=self._now(),
                sleep_fn=self._sleep,
            )
        except CsvFileMissingError as exc:
            return finish(
                SyncRunReport(
                    started_at=started_at,
                    finished_at=started_at,
                    duration_ms=1,
                    status="halted_missing",
                    trigger=trigger,
                    warehouse_name=self.settings.wb_warehouse_name,
                    file_path=str(target_csv),
                    alert_message=f"{exc}. Остатки на WB оставлены без изменений.",
                )
            )
        except CsvFileStaleError as exc:
            return finish(
                SyncRunReport(
                    started_at=started_at,
                    finished_at=started_at,
                    duration_ms=1,
                    status="halted_stale",
                    trigger=trigger,
                    warehouse_name=self.settings.wb_warehouse_name,
                    file_path=str(target_csv),
                    file_mtime=_iso_utc(exc.mtime),
                    file_age_seconds=round(exc.age_seconds, 2),
                    alert_message=f"{exc}. По правилу безопасности остатки на WB не изменены — проверьте выгрузку.",
                )
            )
        except CsvFileUnstableError as exc:
            return finish(
                SyncRunReport(
                    started_at=started_at,
                    finished_at=started_at,
                    duration_ms=1,
                    status="error",
                    trigger=trigger,
                    warehouse_name=self.settings.wb_warehouse_name,
                    file_path=str(target_csv),
                    alert_message=f"Файл выгрузки нестабилен или повреждён: {exc}. Остатки на WB не изменены.",
                )
            )

        failed_items, warnings = self._build_csv_issues(csv_res)
        file_mtime_iso = _iso_utc(csv_res.file_mtime)

        try:
            # 3. Resolve strictly ONLY our target warehouse ("Основной склад")
            warehouse = self.client.select_warehouse(
                warehouse_id=self.settings.wb_warehouse_id,
                warehouse_name=self.settings.wb_warehouse_name,
            )

            # 4. Fetch unshipped orders first so unchanged file + unchanged orders can fast-skip without reloading catalog
            csv_barcode_set = set(csv_res.valid_stocks.keys())
            cached_sku_map = self._catalog_cache.sku_to_chrt if self._catalog_cache else None

            reserved_by_chrt: dict[int, int] = {}
            unshipped_orders_count = 0
            reserved_sig = "disabled"
            if self.settings.reserve_unshipped_orders:
                reserved_by_chrt, unshipped_orders_count, reserved_sig = (
                    self.client.get_unshipped_order_counts(
                        warehouse.id,
                        sku_to_chrt=cached_sku_map,
                    )
                )

            # Fast-skip only if last run succeeded AND both CSV file AND unshipped orders are unchanged
            latest_any = self.store.get_latest_run()
            latest_committed = self.store.get_latest_committed_run()
            can_fast_skip = (
                not force
                and not confirm
                and not dry_run
                and latest_committed is not None
                and latest_committed.get("status") == "success"
                and latest_committed.get("file_hash") == csv_res.content_hash
                and latest_committed.get("reserved_signature") == reserved_sig
                and latest_committed.get("warehouse_id") == warehouse.id
                and (latest_any is None or latest_any.get("status") != "halted_confirmation")
            )
            if can_fast_skip:
                return finish(
                    SyncRunReport(
                        started_at=started_at,
                        finished_at=started_at,
                        duration_ms=1,
                        status="skipped_unchanged",
                        trigger=trigger,
                        warehouse_id=warehouse.id,
                        warehouse_name=warehouse.name,
                        file_path=csv_res.file_path,
                        file_mtime=file_mtime_iso,
                        file_age_seconds=csv_res.file_age_seconds,
                        file_hash=csv_res.content_hash,
                        total_csv_rows=csv_res.total_data_rows,
                        valid_csv_barcodes=len(csv_res.valid_stocks),
                        matched_chrt_ids=int(latest_committed.get("matched_chrt_ids", 0)),
                        multi_sku_merged_count=int(latest_committed.get("multi_sku_merged_count", 0)),
                        unshipped_orders_count=unshipped_orders_count,
                        unshipped_orders_chrt_count=len(reserved_by_chrt),
                        wb_only_untouched_count=int(latest_committed.get("wb_only_untouched_count", 0)),
                        unknown_barcodes_count=int(latest_committed.get("unknown_barcodes_count", 0)),
                        csv_bad_rows_count=len(csv_res.bad_rows),
                        unchanged_count=int(latest_committed.get("matched_chrt_ids", 0)),
                    ),
                    reserved_sig=reserved_sig,
                )

            # Load or refresh full catalog (sort.ascending=True!) for mapping & reconciliation
            catalog = self._get_catalog(csv_barcode_set, force_refresh=force)

            # 5. Reconcile CSV barcodes -> chrtId (summing multi-SKU pairs; isolating partial corruption)
            all_csv_bad_bcs = csv_res.invalid_barcodes | csv_res.conflicting_barcodes
            mapped_targets: dict[int, tuple[list[str], int, int, int]] = {}
            multi_sku_merged_count = 0
            wb_only_untouched_count = 0
            shortage_warnings_count = 0

            for chrt_id, meta in catalog.chrt_to_meta.items():
                skus = meta.skus
                bad_in_pair = [s for s in skus if s in all_csv_bad_bcs]
                valid_in_pair = [s for s in skus if s in csv_res.valid_stocks]

                if bad_in_pair:
                    if len(skus) > 1 and valid_in_pair:
                        failed_items.append(
                            FailedItem(
                                category="multi_sku_corrupted",
                                barcode=", ".join(skus),
                                chrt_id=chrt_id,
                                raw_value="; ".join(
                                    f"{s}={csv_res.valid_stocks.get(s, 'BAD')}" for s in skus
                                ),
                                reason=(
                                    f"Один из склеенных баркодов для chrtId={chrt_id} ({meta.vendor_code}) "
                                    f"повреждён ({', '.join(bad_in_pair)}) — позиция пропущена целиком"
                                ),
                            )
                        )
                    continue

                if not valid_in_pair:
                    wb_only_untouched_count += 1
                    continue

                csv_sum = sum(csv_res.valid_stocks[s] for s in valid_in_pair)
                if len(valid_in_pair) > 1:
                    multi_sku_merged_count += 1

                reserved = reserved_by_chrt.get(chrt_id, 0)
                if csv_sum < reserved:
                    shortage_warnings_count += 1
                    target_amount = 0
                    failed_items.append(
                        FailedItem(
                            category="order_shortage",
                            barcode=", ".join(valid_in_pair),
                            chrt_id=chrt_id,
                            raw_value=f"csv={csv_sum}, orders={reserved}",
                            reason=(
                                f"Дефицит по {meta.vendor_code}: на полке {csv_sum}, "
                                f"неотгруженных заказов {reserved} — отправляем 0"
                            ),
                        )
                    )
                else:
                    target_amount = csv_sum - reserved

                mapped_targets[chrt_id] = (valid_in_pair, csv_sum, reserved, target_amount)

            # Identify valid CSV barcodes missing from WB cards (~20)
            unknown_barcodes = sorted(csv_barcode_set - set(catalog.sku_to_chrt.keys()))
            for bc in unknown_barcodes:
                raw_val = str(csv_res.valid_stocks[bc])
                failed_items.append(
                    FailedItem(
                        category="unknown_barcode",
                        barcode=bc,
                        chrt_id=None,
                        raw_value=raw_val,
                        reason="Баркод есть в CSV, но не найден в карточках WB — пропущен",
                    )
                )

            # 6. Fetch current WB stocks for mapped chrtIds and compute diffs
            mapped_chrt_ids = sorted(mapped_targets.keys())
            current_wb_stocks = (
                self.client.get_stocks(warehouse.id, mapped_chrt_ids) if mapped_chrt_ids else {}
            )

            diffs: list[StockUpdateItem] = []
            unchanged_count = 0
            for chrt_id in mapped_chrt_ids:
                barcodes, csv_sum, reserved, target_amount = mapped_targets[chrt_id]
                meta = catalog.chrt_to_meta[chrt_id]
                prev_amount = current_wb_stocks.get(chrt_id)
                if prev_amount is not None and prev_amount == target_amount:
                    unchanged_count += 1
                    continue
                diffs.append(
                    StockUpdateItem(
                        chrt_id=chrt_id,
                        barcodes=barcodes,
                        vendor_code=meta.vendor_code,
                        tech_size=meta.tech_size,
                        csv_amount=csv_sum,
                        reserved_orders=reserved,
                        target_amount=target_amount,
                        previous_wb_amount=prev_amount,
                        status="dry_run" if dry_run else "updated",
                    )
                )

            # 7. Safety confirmation guardrails before writing (row collapse or mass zeroing)
            if not confirm and not force and not dry_run:
                guard_reasons: list[str] = []
                baseline = self.store.get_latest_healthy_baseline()
                if baseline is not None:
                    prev_rows = int(baseline.get("valid_csv_barcodes", 0) or 0)
                    if prev_rows >= self.settings.min_baseline_rows_for_guard:
                        drop_ratio = (prev_rows - len(csv_res.valid_stocks)) / prev_rows
                        if drop_ratio > self.settings.max_row_drop_ratio:
                            guard_reasons.append(
                                f"Число валидных строк резко упало: было {prev_rows}, стало {len(csv_res.valid_stocks)} "
                                f"(-{drop_ratio * 100:.0f}%, порог {self.settings.max_row_drop_ratio * 100:.0f}%)"
                            )

                previously_positive = sum(
                    1 for ch in mapped_chrt_ids if (current_wb_stocks.get(ch) or 0) > 0
                )
                dropping_to_zero = sum(
                    1
                    for item in diffs
                    if (item.previous_wb_amount or 0) > 0 and item.target_amount == 0
                )
                if previously_positive >= self.settings.min_baseline_rows_for_guard:
                    zero_ratio = dropping_to_zero / previously_positive
                    if zero_ratio > self.settings.max_mass_zero_ratio:
                        guard_reasons.append(
                            f"Массовое обнуление: {dropping_to_zero} из {previously_positive} положительных "
                            f"позиций обнуляются за один проход ({zero_ratio * 100:.0f}%)"
                        )

                if guard_reasons:
                    reason_text = "; ".join(guard_reasons)
                    return finish(
                        SyncRunReport(
                            started_at=started_at,
                            finished_at=started_at,
                            duration_ms=1,
                            status="halted_confirmation",
                            trigger=trigger,
                            warehouse_id=warehouse.id,
                            warehouse_name=warehouse.name,
                            file_path=csv_res.file_path,
                            file_mtime=file_mtime_iso,
                            file_age_seconds=csv_res.file_age_seconds,
                            file_hash=csv_res.content_hash,
                            total_csv_rows=csv_res.total_data_rows,
                            valid_csv_barcodes=len(csv_res.valid_stocks),
                            matched_chrt_ids=len(mapped_targets),
                            multi_sku_merged_count=multi_sku_merged_count,
                            unshipped_orders_count=unshipped_orders_count,
                            unshipped_orders_chrt_count=len(reserved_by_chrt),
                            shortage_warnings_count=shortage_warnings_count,
                            wb_only_untouched_count=wb_only_untouched_count,
                            unknown_barcodes_count=len(unknown_barcodes),
                            csv_bad_rows_count=len(csv_res.bad_rows),
                            unchanged_count=unchanged_count,
                            alert_message=f"Требуется подтверждение оператора: {reason_text}",
                            confirmation_required=True,
                            confirmation_reason=reason_text,
                            updated_items=diffs,
                            failed_items=failed_items,
                            warnings=warnings,
                        ),
                        reserved_sig=reserved_sig,
                    )

            # 8. Dry-run exits before any PUT requests
            if dry_run:
                return finish(
                    SyncRunReport(
                        started_at=started_at,
                        finished_at=started_at,
                        duration_ms=1,
                        status="dry_run",
                        trigger=trigger,
                        warehouse_id=warehouse.id,
                        warehouse_name=warehouse.name,
                        file_path=csv_res.file_path,
                        file_mtime=file_mtime_iso,
                        file_age_seconds=csv_res.file_age_seconds,
                        file_hash=csv_res.content_hash,
                        total_csv_rows=csv_res.total_data_rows,
                        valid_csv_barcodes=len(csv_res.valid_stocks),
                        matched_chrt_ids=len(mapped_targets),
                        multi_sku_merged_count=multi_sku_merged_count,
                        unshipped_orders_count=unshipped_orders_count,
                        unshipped_orders_chrt_count=len(reserved_by_chrt),
                        shortage_warnings_count=shortage_warnings_count,
                        wb_only_untouched_count=wb_only_untouched_count,
                        unknown_barcodes_count=len(unknown_barcodes),
                        csv_bad_rows_count=len(csv_res.bad_rows),
                        unchanged_count=unchanged_count,
                        updated_count=len(diffs),
                        updated_items=diffs,
                        failed_items=failed_items,
                        warnings=warnings,
                    ),
                    reserved_sig=reserved_sig,
                )

            # 9. Push changed diffs in batches <= 1000
            updated_count = 0
            api_failed_count = 0
            if diffs:
                succeeded_ids, failed_reasons = self.client.update_stocks(
                    warehouse.id,
                    [(item.chrt_id, item.target_amount) for item in diffs],
                )
                for item in diffs:
                    if item.chrt_id in succeeded_ids:
                        item.status = "updated"
                        updated_count += 1
                    else:
                        err = failed_reasons.get(item.chrt_id, "Неизвестная ошибка WB API")
                        item.status = "failed"
                        item.error = scrub_token(err, self.settings.wb_api_token)
                        api_failed_count += 1
                        failed_items.append(
                            FailedItem(
                                category="wb_api_error",
                                barcode=", ".join(item.barcodes),
                                chrt_id=item.chrt_id,
                                raw_value=str(item.target_amount),
                                reason=item.error,
                            )
                        )

            if api_failed_count > 0 and updated_count == 0:
                final_status = "error"
                alert_msg = f"Все обновления остатков ({api_failed_count}) отклонены WB API"
            elif api_failed_count > 0:
                final_status = "partial"
                alert_msg = (
                    f"Обновлено {updated_count} позиций, но {api_failed_count} позиций "
                    f"вернули ошибку WB API и пропущены"
                )
            else:
                final_status = "success"
                alert_msg = ""

            return finish(
                SyncRunReport(
                    started_at=started_at,
                    finished_at=started_at,
                    duration_ms=1,
                    status=final_status,
                    trigger=trigger,
                    warehouse_id=warehouse.id,
                    warehouse_name=warehouse.name,
                    file_path=csv_res.file_path,
                    file_mtime=file_mtime_iso,
                    file_age_seconds=csv_res.file_age_seconds,
                    file_hash=csv_res.content_hash,
                    total_csv_rows=csv_res.total_data_rows,
                    valid_csv_barcodes=len(csv_res.valid_stocks),
                    matched_chrt_ids=len(mapped_targets),
                    multi_sku_merged_count=multi_sku_merged_count,
                    unshipped_orders_count=unshipped_orders_count,
                    unshipped_orders_chrt_count=len(reserved_by_chrt),
                    shortage_warnings_count=shortage_warnings_count,
                    wb_only_untouched_count=wb_only_untouched_count,
                    unknown_barcodes_count=len(unknown_barcodes),
                    csv_bad_rows_count=len(csv_res.bad_rows),
                    unchanged_count=unchanged_count,
                    updated_count=updated_count,
                    api_failed_count=api_failed_count,
                    alert_message=alert_msg,
                    updated_items=diffs,
                    failed_items=failed_items,
                    warnings=warnings,
                ),
                reserved_sig=reserved_sig,
            )

        except WBAuthError as exc:
            return finish(
                SyncRunReport(
                    started_at=started_at,
                    finished_at=started_at,
                    duration_ms=1,
                    status="halted_auth",
                    trigger=trigger,
                    warehouse_name=self.settings.wb_warehouse_name,
                    file_path=csv_res.file_path,
                    file_mtime=file_mtime_iso,
                    file_age_seconds=csv_res.file_age_seconds,
                    file_hash=csv_res.content_hash,
                    total_csv_rows=csv_res.total_data_rows,
                    valid_csv_barcodes=len(csv_res.valid_stocks),
                    alert_message=str(exc),
                    failed_items=failed_items,
                    warnings=warnings,
                )
            )
        except (WBWarehouseError, WBClientError) as exc:
            return finish(
                SyncRunReport(
                    started_at=started_at,
                    finished_at=started_at,
                    duration_ms=1,
                    status="error",
                    trigger=trigger,
                    warehouse_name=self.settings.wb_warehouse_name,
                    file_path=csv_res.file_path,
                    file_mtime=file_mtime_iso,
                    file_age_seconds=csv_res.file_age_seconds,
                    file_hash=csv_res.content_hash,
                    total_csv_rows=csv_res.total_data_rows,
                    valid_csv_barcodes=len(csv_res.valid_stocks),
                    alert_message=str(exc),
                    failed_items=failed_items,
                    warnings=warnings,
                )
            )
        except Exception as exc:
            logger.exception("Непредвиденная ошибка синхронизации")
            return finish(
                SyncRunReport(
                    started_at=started_at,
                    finished_at=started_at,
                    duration_ms=1,
                    status="error",
                    trigger=trigger,
                    warehouse_name=self.settings.wb_warehouse_name,
                    file_path=csv_res.file_path,
                    file_mtime=file_mtime_iso,
                    file_age_seconds=csv_res.file_age_seconds,
                    file_hash=csv_res.content_hash,
                    total_csv_rows=csv_res.total_data_rows,
                    valid_csv_barcodes=len(csv_res.valid_stocks),
                    alert_message=f"Внутренняя ошибка сервиса: {exc}",
                    failed_items=failed_items,
                    warnings=warnings,
                )
            )
