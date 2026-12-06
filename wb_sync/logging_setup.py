from __future__ import annotations

import json
import logging
from datetime import datetime, timezone
from logging.handlers import RotatingFileHandler
from pathlib import Path
from typing import Any, Mapping

SENSITIVE_HEADER_KEYS = {
    "authorization",
    "proxy-authorization",
    "cookie",
    "set-cookie",
    "x-api-key",
    "x-token",
}

REDACTED = "***REDACTED***"


def sanitize_headers(headers: Mapping[str, Any] | None) -> dict[str, str]:
    """Return a copy of HTTP headers with secrets strictly masked."""
    if not headers:
        return {}
    cleaned: dict[str, str] = {}
    for key, value in headers.items():
        if key.lower() in SENSITIVE_HEADER_KEYS:
            cleaned[key] = REDACTED
        else:
            cleaned[key] = str(value)
    return cleaned


def scrub_token(text: str, secret_token: str = "") -> str:
    """Ensure raw secret token never slips into a log message or response dump."""
    if not secret_token or not text:
        return text
    return text.replace(secret_token, REDACTED)


class ApiExchangeLogger:
    """Structured rotating JSONL logger for full WB HTTP request/response audit."""

    def __init__(
        self,
        log_dir: Path,
        max_bytes: int = 10 * 1024 * 1024,
        backup_count: int = 5,
        secret_token: str = "",
    ) -> None:
        self.log_dir = Path(log_dir)
        self.log_dir.mkdir(parents=True, exist_ok=True)
        self.jsonl_path = self.log_dir / "wb_api.jsonl"
        self.secret_token = secret_token

        logger_name = f"wb_sync.api_audit.{self.jsonl_path.resolve()}"
        self._logger = logging.getLogger(logger_name)
        self._logger.setLevel(logging.INFO)
        self._logger.propagate = False
        self._logger.handlers.clear()

        handler = RotatingFileHandler(
            self.jsonl_path,
            maxBytes=max_bytes,
            backupCount=backup_count,
            encoding="utf-8",
        )
        handler.setFormatter(logging.Formatter("%(message)s"))
        self._logger.addHandler(handler)

    def log_exchange(
        self,
        *,
        method: str,
        url: str,
        request_headers: Mapping[str, Any],
        request_body: Any,
        response_status: int | None,
        response_headers: Mapping[str, Any] | None,
        response_body: str,
        duration_ms: int,
        attempt: int = 1,
        error: str = "",
    ) -> dict[str, Any]:
        safe_req_headers = sanitize_headers(request_headers)
        safe_resp_headers = sanitize_headers(response_headers)
        safe_resp_body = scrub_token(response_body, self.secret_token)
        safe_error = scrub_token(error, self.secret_token)

        req_body_serialized: Any = request_body
        if isinstance(request_body, str):
            req_body_serialized = scrub_token(request_body, self.secret_token)
        elif request_body is not None:
            raw_json = json.dumps(request_body, ensure_ascii=False)
            if self.secret_token and self.secret_token in raw_json:
                req_body_serialized = json.loads(scrub_token(raw_json, self.secret_token))

        record = {
            "ts": datetime.now(timezone.utc).isoformat(),
            "method": method,
            "url": scrub_token(url, self.secret_token),
            "attempt": attempt,
            "duration_ms": duration_ms,
            "request": {
                "headers": safe_req_headers,
                "body": req_body_serialized,
            },
            "response": {
                "status": response_status,
                "headers": safe_resp_headers,
                "body": safe_resp_body,
            },
            "error": safe_error,
        }
        self._logger.info(json.dumps(record, ensure_ascii=False))
        return record

    def read_recent(self, limit: int = 50) -> list[dict[str, Any]]:
        if not self.jsonl_path.exists():
            return []
        try:
            lines = self.jsonl_path.read_text(encoding="utf-8").splitlines()
        except OSError:
            return []
        recent = lines[-limit:]
        out: list[dict[str, Any]] = []
        for line in reversed(recent):
            try:
                out.append(json.loads(line))
            except json.JSONDecodeError:
                continue
        return out

    def close(self) -> None:
        for h in list(self._logger.handlers):
            h.close()
            self._logger.removeHandler(h)


def setup_app_logging(
    log_dir: Path,
    max_bytes: int = 10 * 1024 * 1024,
    backup_count: int = 5,
) -> logging.Logger:
    log_dir = Path(log_dir)
    log_dir.mkdir(parents=True, exist_ok=True)
    app_log_path = log_dir / "app.log"

    root = logging.getLogger("wb_sync")
    root.setLevel(logging.INFO)
    root.propagate = False
    for h in list(root.handlers):
        h.close()
        root.removeHandler(h)

    fmt = logging.Formatter("%(asctime)s [%(levelname)s] %(name)s: %(message)s")

    file_handler = RotatingFileHandler(
        app_log_path,
        maxBytes=max_bytes,
        backupCount=backup_count,
        encoding="utf-8",
    )
    file_handler.setFormatter(fmt)

    stream_handler = logging.StreamHandler()
    stream_handler.setFormatter(fmt)

    root.addHandler(file_handler)
    root.addHandler(stream_handler)
    return root
