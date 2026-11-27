"""Credential hygiene helpers.

The NASA FIRMS MAP_KEY is part of the request *path* used by the Area API, so
any accidental URL logging (including library debug logs) would leak it. These
helpers keep secrets out of application logs and out of stored error strings.
"""

from __future__ import annotations

import logging
import re
from typing import Any

# Generic key/value pairs such as `MAP_KEY=abc` or `token: abc`.
_KEY_PAIR = re.compile(r"(?i)\b(map[_-]?key|api[_-]?key|token|secret|password)\b(\s*[=:/]\s*)([^\s&,;]+)")
# FIRMS URLs embed the key as a path segment: /api/area/csv/<key>/<source>/...
_FIRMS_URL = re.compile(r"(/api/(?:area|country)/csv/)([^/\s]+)(/)", re.IGNORECASE)
_MAX_DETAIL = 500


def _configured_secrets() -> tuple[str, ...]:
    try:
        from app.config import get_settings

        key = get_settings().firms_map_key
        return (key,) if key else ()
    except Exception:  # noqa: BLE001 - redaction must never raise
        return ()


def redact(text: Any, extra_secrets: tuple[str, ...] = ()) -> str:
    """Return text with known/obvious credential values replaced by [REDACTED]."""
    value = str(text)
    for secret in (*extra_secrets, *_configured_secrets()):
        if secret and len(secret) >= 4:
            value = value.replace(secret, "[REDACTED]")
    value = _FIRMS_URL.sub(r"\1[REDACTED]\3", value)
    value = _KEY_PAIR.sub(r"\1\2[REDACTED]", value)
    return value


def safe_error_detail(exc: BaseException, extra_secrets: tuple[str, ...] = ()) -> str:
    """A short, log-safe description that still identifies the failure class."""
    message = redact(str(exc), extra_secrets).strip().replace("\n", " ")
    if not message:
        message = "no exception message"
    return f"{type(exc).__name__}: {message}"[:_MAX_DETAIL]


class RedactionFilter(logging.Filter):
    """Attach to a logging handler so no record can print a MAP_KEY."""

    def filter(self, record: logging.LogRecord) -> bool:
        record.msg = redact(record.msg)
        if record.args:
            if isinstance(record.args, dict):
                record.args = {key: redact(value) for key, value in record.args.items()}
            else:
                record.args = tuple(redact(arg) if isinstance(arg, str) else arg for arg in record.args)
        if record.exc_text:
            record.exc_text = redact(record.exc_text)
        return True


def install_redaction_filter() -> None:
    for handler in logging.getLogger().handlers:
        if not any(isinstance(item, RedactionFilter) for item in handler.filters):
            handler.addFilter(RedactionFilter())
