from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Literal, Optional


RunStatus = Literal[
    "success",
    "partial",
    "skipped_unchanged",
    "dry_run",
    "halted_stale",
    "halted_missing",
    "halted_confirmation",
    "halted_auth",
    "error",
]


@dataclass
class CsvIssue:
    line_number: int
    barcode: str
    raw_value: str
    reason: str
    severity: Literal["error", "warning"] = "error"

    def to_dict(self) -> dict[str, Any]:
        return {
            "line_number": self.line_number,
            "barcode": self.barcode,
            "raw_value": self.raw_value,
            "reason": self.reason,
            "severity": self.severity,
        }


@dataclass
class CsvParseResult:
    file_path: str
    file_mtime: float
    file_age_seconds: float
    file_size_bytes: int
    content_hash: str
    encoding: str
    total_data_rows: int
    valid_stocks: dict[str, int]  # barcode -> validated non-negative stock
    bad_rows: list[CsvIssue] = field(default_factory=list)
    warnings: list[CsvIssue] = field(default_factory=list)
    conflicting_barcodes: set[str] = field(default_factory=set)
    invalid_barcodes: set[str] = field(default_factory=set)


@dataclass
class CardMeta:
    chrt_id: int
    nm_id: int
    vendor_code: str
    title: str
    tech_size: str
    skus: list[str]


@dataclass
class CatalogSnapshot:
    cards_count: int
    sku_to_chrt: dict[str, int]
    chrt_to_meta: dict[int, CardMeta]
    fetched_at: float


@dataclass
class WarehouseInfo:
    id: int
    name: str
    office_id: int = 0
    cargo_type: int = 0
    delivery_type: int = 0

    def to_dict(self) -> dict[str, Any]:
        return {
            "id": self.id,
            "name": self.name,
            "office_id": self.office_id,
            "cargo_type": self.cargo_type,
            "delivery_type": self.delivery_type,
        }


@dataclass
class StockUpdateItem:
    chrt_id: int
    barcodes: list[str]
    vendor_code: str
    tech_size: str
    csv_amount: int
    reserved_orders: int
    target_amount: int
    previous_wb_amount: Optional[int]
    status: Literal["updated", "failed", "dry_run"] = "updated"
    error: str = ""

    def to_dict(self) -> dict[str, Any]:
        return {
            "chrt_id": self.chrt_id,
            "barcodes": self.barcodes,
            "vendor_code": self.vendor_code,
            "tech_size": self.tech_size,
            "csv_amount": self.csv_amount,
            "reserved_orders": self.reserved_orders,
            "target_amount": self.target_amount,
            "previous_wb_amount": self.previous_wb_amount,
            "status": self.status,
            "error": self.error,
        }


@dataclass
class FailedItem:
    category: Literal[
        "csv_invalid",
        "csv_conflict",
        "unknown_barcode",
        "multi_sku_corrupted",
        "wb_api_error",
        "order_shortage",
    ]
    barcode: str
    chrt_id: Optional[int]
    raw_value: str
    reason: str
    line_number: Optional[int] = None

    def to_dict(self) -> dict[str, Any]:
        return {
            "category": self.category,
            "barcode": self.barcode,
            "chrt_id": self.chrt_id,
            "raw_value": self.raw_value,
            "reason": self.reason,
            "line_number": self.line_number,
        }


@dataclass
class SyncRunReport:
    started_at: str
    finished_at: str
    duration_ms: int
    status: RunStatus
    trigger: str
    warehouse_id: Optional[int] = None
    warehouse_name: str = ""
    file_path: str = ""
    file_mtime: Optional[str] = None
    file_age_seconds: Optional[float] = None
    file_hash: str = ""
    total_csv_rows: int = 0
    valid_csv_barcodes: int = 0
    matched_chrt_ids: int = 0
    multi_sku_merged_count: int = 0
    unshipped_orders_count: int = 0
    unshipped_orders_chrt_count: int = 0
    shortage_warnings_count: int = 0
    wb_only_untouched_count: int = 0
    unknown_barcodes_count: int = 0
    csv_bad_rows_count: int = 0
    unchanged_count: int = 0
    updated_count: int = 0
    api_failed_count: int = 0
    api_requests_count: int = 0
    alert_message: str = ""
    confirmation_required: bool = False
    confirmation_reason: str = ""
    updated_items: list[StockUpdateItem] = field(default_factory=list)
    failed_items: list[FailedItem] = field(default_factory=list)
    warnings: list[dict[str, Any]] = field(default_factory=list)
    run_id: Optional[int] = None

    def to_summary_dict(self) -> dict[str, Any]:
        return {
            "run_id": self.run_id,
            "started_at": self.started_at,
            "finished_at": self.finished_at,
            "duration_ms": self.duration_ms,
            "status": self.status,
            "trigger": self.trigger,
            "warehouse_id": self.warehouse_id,
            "warehouse_name": self.warehouse_name,
            "file_path": self.file_path,
            "file_mtime": self.file_mtime,
            "file_age_seconds": self.file_age_seconds,
            "file_hash": self.file_hash,
            "total_csv_rows": self.total_csv_rows,
            "valid_csv_barcodes": self.valid_csv_barcodes,
            "matched_chrt_ids": self.matched_chrt_ids,
            "multi_sku_merged_count": self.multi_sku_merged_count,
            "unshipped_orders_count": self.unshipped_orders_count,
            "unshipped_orders_chrt_count": self.unshipped_orders_chrt_count,
            "shortage_warnings_count": self.shortage_warnings_count,
            "wb_only_untouched_count": self.wb_only_untouched_count,
            "unknown_barcodes_count": self.unknown_barcodes_count,
            "csv_bad_rows_count": self.csv_bad_rows_count,
            "unchanged_count": self.unchanged_count,
            "updated_count": self.updated_count,
            "api_failed_count": self.api_failed_count,
            "api_requests_count": self.api_requests_count,
            "alert_message": self.alert_message,
            "confirmation_required": self.confirmation_required,
            "confirmation_reason": self.confirmation_reason,
        }
