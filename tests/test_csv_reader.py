from __future__ import annotations

import os
import time
from pathlib import Path

import pytest

from wb_sync.csv_reader import (
    CsvFileMissingError,
    CsvFileStaleError,
    CsvFileUnstableError,
    parse_stocks_csv,
    read_stable_bytes,
)


def test_parse_valid_utf8_bom_and_cp1251(tmp_path: Path) -> None:
    p_bom = tmp_path / "bom.csv"
    p_bom.write_bytes("баркод;остаток\r\n2000000000011;15\r\n2000000000028;0\r\n".encode("utf-8-sig"))
    res_bom = parse_stocks_csv(p_bom, stability_wait_sec=0)
    assert res_bom.valid_stocks == {"2000000000011": 15, "2000000000028": 0}
    assert res_bom.bad_rows == []
    assert res_bom.encoding in {"utf-8-sig", "utf-8"}

    p_cp = tmp_path / "cp1251.csv"
    p_cp.write_bytes("баркод;остаток\r\n2000000000035;7\r\n".encode("cp1251"))
    res_cp = parse_stocks_csv(p_cp, stability_wait_sec=0)
    assert res_cp.valid_stocks == {"2000000000035": 7}
    assert res_cp.encoding == "cp1251"


def test_parse_dirty_rows_and_duplicates(tmp_path: Path) -> None:
    p = tmp_path / "dirty.csv"
    p.write_text(
        "\n".join(
            [
                "баркод;остаток",
                "2000000000011;10",
                "2090063613468;",       # empty
                "2085161581818;н/д",    # non-numeric
                "2071459476140;-1",     # negative
                "2085214129738;12,5",   # decimal comma
                "2038229553142;12.5",   # decimal dot
                "bad_bc;5",             # bad barcode
                "2071649870536;61",     # identical dup #1
                "2071649870536;61",     # identical dup #2
                "2054147913721;40",     # conflicting dup #1
                "2054147913721;0",      # conflicting dup #2
                "2000000000099;5",      # valid + invalid combo
                "2000000000099;н/д",
            ]
        ),
        encoding="utf-8",
    )
    res = parse_stocks_csv(p, stability_wait_sec=0)

    assert res.valid_stocks == {
        "2000000000011": 10,
        "2071649870536": 61,
    }
    assert "2054147913721" in res.conflicting_barcodes
    assert "2000000000099" in res.conflicting_barcodes
    assert {"2090063613468", "2085161581818", "2071459476140", "2085214129738", "2038229553142"} <= res.invalid_barcodes
    assert len(res.warnings) == 1
    assert res.warnings[0].barcode == "2071649870536"
    assert len(res.bad_rows) == 9  # 7 row-level bad + 1 conflicting dup + 1 valid/invalid mix


def test_missing_and_stale_files(tmp_path: Path) -> None:
    missing = tmp_path / "absent.csv"
    with pytest.raises(CsvFileMissingError):
        parse_stocks_csv(missing, stability_wait_sec=0)

    stale = tmp_path / "stale.csv"
    stale.write_text("баркод;остаток\n2000000000011;5\n", encoding="utf-8")
    old_ts = time.time() - 7200
    os.utime(stale, (old_ts, old_ts))

    with pytest.raises(CsvFileStaleError) as exc_info:
        parse_stocks_csv(stale, stale_file_seconds=3600, stability_wait_sec=0)
    assert exc_info.value.age_seconds >= 7100

    res = parse_stocks_csv(stale, stale_file_seconds=3600, ignore_stale=True, stability_wait_sec=0)
    assert res.valid_stocks == {"2000000000011": 5}


def test_empty_and_unstable_overwrite_protection(tmp_path: Path) -> None:
    empty = tmp_path / "empty.csv"
    empty.write_bytes(b"")
    with pytest.raises(CsvFileUnstableError):
        parse_stocks_csv(empty, stability_wait_sec=0)

    p = tmp_path / "changing.csv"
    p.write_text("баркод;остаток\n2000000000011;1\n", encoding="utf-8")

    # Mutate file inside sleep callback to simulate non-atomic writer in progress
    counter = {"n": 0}

    def mutating_sleep(_sec: float) -> None:
        counter["n"] += 1
        p.write_text(f"баркод;остаток\n2000000000011;{counter['n']}\n" + (" " * counter["n"]), encoding="utf-8")

    with pytest.raises(CsvFileUnstableError):
        read_stable_bytes(p, stability_wait_sec=0.01, max_attempts=3, sleep_fn=mutating_sleep)
