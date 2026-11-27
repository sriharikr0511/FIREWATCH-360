import logging

from app.services.security import RedactionFilter, redact, safe_error_detail


def test_redact_removes_firms_map_key_from_url_path_and_key_pairs():
    secret = "0123456789abcdef0123456789abcdef"
    text = f"GET https://firms.modaps.eosdis.nasa.gov/api/area/csv/{secret}/VIIRS_SNPP_NRT/world/1 and MAP_KEY={secret}"
    cleaned = redact(text)
    assert secret not in cleaned
    assert "/api/area/csv/[REDACTED]/" in cleaned
    assert "MAP_KEY=[REDACTED]" in cleaned


def test_redact_removes_explicit_secret_values():
    secret = "private-map-key-value"
    assert secret not in redact(f"request failed for {secret}", (secret,))


def test_safe_error_detail_keeps_class_but_redacts_secret():
    secret = "0123456789abcdef0123456789abcdef"
    detail = safe_error_detail(RuntimeError(f"database is locked while reading {secret}"), (secret,))
    assert detail.startswith("RuntimeError:")
    assert "database is locked" in detail
    assert secret not in detail
    assert detail.count("\n") == 0


def test_logging_filter_redacts_message_and_args():
    secret = "0123456789abcdef0123456789abcdef"
    record = logging.LogRecord("test", logging.ERROR, __file__, 1, "key %s", (f"MAP_KEY={secret}",), None)
    RedactionFilter().filter(record)
    rendered = record.getMessage()
    assert secret not in rendered
    assert "REDACTED" in rendered
