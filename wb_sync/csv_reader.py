from __future__ import annotations

import hashlib
import re
import time
from pathlib import Path
from typing import Callable

from wb_sync.models import CsvIssue, CsvParseResult

BARCODE_RE = re.compile(r"^\d{6,20}$")
NON_NEG_INT_RE = re.compile(r"^\d+$")


class CsvFileMissingError(Exception):
    """Raised when stocks.csv does not exist."""


class CsvFileStaleError(Exception):
    """Raised when stocks.csv has not been updated within allowed threshold."""

    def __init__(self, message: str, age_seconds: float, mtime: float) -> None:
        super().__init__(message)
        self.age_seconds = age_seconds
        self.mtime = mtime


class CsvFileUnstableError(Exception):
    """Raised when stocks.csv is still being overwritten in-place or is truncated."""


def read_stable_bytes(
    path: Path,
    *,
    stability_wait_sec: float = 0.4,
    max_attempts: int = 5,
    sleep_fn: Callable[[float], None] = time.sleep,
) -> tuple[bytes, float, int]:
    """Read file only when size and mtime remain stable across a short window.

    Protects against non-atomic in-place overwrites by the warehouse software.
    """
    if not path.exists() or not path.is_file():
        raise CsvFileMissingError(f"Файл выгрузки не найден: {path}")

    for _ in range(max_attempts):
        stat1 = path.stat()
        if stability_wait_sec > 0:
            sleep_fn(stability_wait_sec)
        if not path.exists():
            raise CsvFileMissingError(f"Файл выгрузки исчез во время чтения: {path}")
        stat2 = path.stat()
        if stat1.st_size == stat2.st_size and stat1.st_mtime_ns == stat2.st_mtime_ns:
            data = path.read_bytes()
            stat3 = path.stat()
            if len(data) == stat3.st_size and stat3.st_mtime_ns == stat2.st_mtime_ns:
                return data, stat3.st_mtime, stat3.st_size
    raise CsvFileUnstableError(
        f"Файл {path} перезаписывается в момент чтения и не стабилизировался за {max_attempts} попыток"
    )


def decode_csv_bytes(raw: bytes) -> tuple[str, str]:
    """Decode warehouse CSV supporting UTF-8 (with/without BOM) and Windows-1251."""
    for enc in ("utf-8-sig", "utf-8", "cp1251"):
        try:
            text = raw.decode(enc)
            first_line = text.splitlines()[0].lower() if text.splitlines() else ""
            if "баркод" in first_line or "barcode" in first_line or ";" in first_line:
                return text, enc
        except UnicodeDecodeError:
            continue
    raise CsvFileUnstableError("Не удалось декодировать файл stocks.csv (ожидается UTF-8 или Windows-1251)")


def parse_stocks_csv(
    path: Path,
    *,
    stale_file_seconds: int = 3600,
    ignore_stale: bool = False,
    stability_wait_sec: float = 0.4,
    stability_attempts: int = 5,
    now_ts: float | None = None,
    sleep_fn: Callable[[float], None] = time.sleep,
) -> CsvParseResult:
    """Validate freshness, read stably, parse rows, isolate bad/conflicting entries."""
    raw, mtime, size_bytes = read_stable_bytes(
        path,
        stability_wait_sec=stability_wait_sec,
        max_attempts=stability_attempts,
        sleep_fn=sleep_fn,
    )
    now = time.time() if now_ts is None else now_ts
    age_seconds = max(0.0, now - mtime)

    if not ignore_stale and age_seconds > stale_file_seconds:
        raise CsvFileStaleError(
            f"Файл не обновлялся {int(age_seconds // 60)} мин (порог {stale_file_seconds // 60} мин)",
            age_seconds=age_seconds,
            mtime=mtime,
        )

    if size_bytes == 0:
        raise CsvFileUnstableError("Файл stocks.csv пуст (возможна незавершённая перезапись)")

    text, encoding = decode_csv_bytes(raw)
    lines = text.splitlines()
    if not lines:
        raise CsvFileUnstableError("Файл stocks.csv не содержит строк")

    header_parts = [p.strip().lower() for p in lines[0].split(";")]
    if len(header_parts) != 2 or header_parts[0] not in {"баркод", "barcode", "sku"}:
        raise CsvFileUnstableError(
            f"Неожиданный заголовок CSV: {lines[0]!r} (ожидается 'баркод;остаток')"
        )

    content_hash = hashlib.sha256(raw).hexdigest()

    # First pass: collect all occurrences per barcode and classify row-level errors
    valid_occurrences: dict[str, list[tuple[int, int]]] = {}
    bad_rows: list[CsvIssue] = []
    warnings: list[CsvIssue] = []
    invalid_barcodes: set[str] = set()
    total_data_rows = 0

    for line_no, raw_line in enumerate(lines[1:], start=2):
        if not raw_line.strip():
            continue
        total_data_rows += 1
        parts = raw_line.split(";")
        if len(parts) != 2:
            bad_rows.append(
                CsvIssue(
                    line_number=line_no,
                    barcode=parts[0].strip() if parts else "",
                    raw_value=raw_line,
                    reason=f"Неверное число колонок ({len(parts)}, ожидается 2)",
                )
            )
            continue

        barcode = parts[0].strip()
        raw_qty = parts[1].strip()

        if not BARCODE_RE.match(barcode):
            bad_rows.append(
                CsvIssue(
                    line_number=line_no,
                    barcode=barcode,
                    raw_value=raw_qty,
                    reason="Некорректный формат баркода",
                )
            )
            if barcode:
                invalid_barcodes.add(barcode)
            continue

        if raw_qty == "":
            bad_rows.append(
                CsvIssue(
                    line_number=line_no,
                    barcode=barcode,
                    raw_value="",
                    reason="Пустое значение остатка",
                )
            )
            invalid_barcodes.add(barcode)
            continue

        if raw_qty.startswith("-"):
            bad_rows.append(
                CsvIssue(
                    line_number=line_no,
                    barcode=barcode,
                    raw_value=raw_qty,
                    reason="Отрицательный остаток",
                )
            )
            invalid_barcodes.add(barcode)
            continue

        if "," in raw_qty or "." in raw_qty:
            bad_rows.append(
                CsvIssue(
                    line_number=line_no,
                    barcode=barcode,
                    raw_value=raw_qty,
                    reason="Дробное значение остатка (ожидается целое число)",
                )
            )
            invalid_barcodes.add(barcode)
            continue

        if not NON_NEG_INT_RE.match(raw_qty):
            bad_rows.append(
                CsvIssue(
                    line_number=line_no,
                    barcode=barcode,
                    raw_value=raw_qty,
                    reason="Нечисловое значение остатка",
                )
            )
            invalid_barcodes.add(barcode)
            continue

        qty = int(raw_qty)
        valid_occurrences.setdefault(barcode, []).append((line_no, qty))

    if total_data_rows == 0:
        raise CsvFileUnstableError("В файле stocks.csv есть только заголовок и 0 строк данных")

    # Second pass: resolve duplicate barcodes (identical -> dedupe + warn; conflicting -> skip + error)
    valid_stocks: dict[str, int] = {}
    conflicting_barcodes: set[str] = set()

    for barcode, occs in valid_occurrences.items():
        if barcode in invalid_barcodes:
            # Same barcode had both a valid row and an invalid row -> treat as conflict, skip safely
            conflicting_barcodes.add(barcode)
            bad_rows.append(
                CsvIssue(
                    line_number=occs[0][0],
                    barcode=barcode,
                    raw_value=str(occs[0][1]),
                    reason="Баркод встречается и в валидной, и в битой строке — пропущен",
                )
            )
            continue

        unique_vals = {qty for _, qty in occs}
        if len(occs) == 1:
            valid_stocks[barcode] = occs[0][1]
        elif len(unique_vals) == 1:
            valid_stocks[barcode] = occs[0][1]
            line_list = ", ".join(str(ln) for ln, _ in occs)
            warnings.append(
                CsvIssue(
                    line_number=occs[0][0],
                    barcode=barcode,
                    raw_value=str(occs[0][1]),
                    reason=f"Дубликат баркода с одинаковым остатком (строки {line_list}) — учтён один раз",
                    severity="warning",
                )
            )
        else:
            conflicting_barcodes.add(barcode)
            details = ", ".join(f"стр.{ln}={qty}" for ln, qty in occs)
            bad_rows.append(
                CsvIssue(
                    line_number=occs[0][0],
                    barcode=barcode,
                    raw_value=", ".join(str(qty) for _, qty in occs),
                    reason=f"Конфликт дубликатов баркода в одном файле ({details}) — пропущен",
                )
            )

    return CsvParseResult(
        file_path=str(path),
        file_mtime=mtime,
        file_age_seconds=round(age_seconds, 2),
        file_size_bytes=size_bytes,
        content_hash=content_hash,
        encoding=encoding,
        total_data_rows=total_data_rows,
        valid_stocks=valid_stocks,
        bad_rows=bad_rows,
        warnings=warnings,
        conflicting_barcodes=conflicting_barcodes,
        invalid_barcodes=invalid_barcodes,
    )
