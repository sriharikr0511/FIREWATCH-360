from datetime import datetime, timezone

import httpx
import pytest

from app.services.firms_client import FirmsAPIError, FirmsClient, parse_csv
from app.config import get_settings


def test_csv_parsing_normalizes_viirs_categories_and_utc(sample_csv):
    records = parse_csv(sample_csv, "VIIRS_NOAA20_NRT", ingested_at=datetime(2026, 1, 1, tzinfo=timezone.utc))
    assert len(records) == 2
    first = records[0]
    assert first["satellite"] == "NOAA-20"
    assert first["source"] == "VIIRS_NOAA20_NRT"
    assert first["confidence"] == "high"
    assert first["brightness"] == 340.1
    assert first["frp"] == 110.5
    assert first["acq_time"] == "0915"
    assert first["acquired_at"].endswith("+00:00")


def test_confidence_is_categorical_not_percentage(sample_csv):
    records = parse_csv(sample_csv, "VIIRS_SNPP_NRT")
    assert [r["confidence"] for r in records] == ["high", "nominal"]
    assert isinstance(records[0]["confidence"], str)


def test_detection_identifier_is_deterministic(sample_csv):
    assert parse_csv(sample_csv, "VIIRS_SNPP_NRT")[0]["id"] == parse_csv(sample_csv, "VIIRS_SNPP_NRT")[0]["id"]
    assert parse_csv(sample_csv, "VIIRS_SNPP_NRT")[0]["id"] != parse_csv(sample_csv, "VIIRS_NOAA21_NRT")[0]["id"]


def test_empty_csv_is_valid_empty_result():
    assert parse_csv("", "VIIRS_SNPP_NRT") == []
    assert parse_csv("latitude,longitude,acq_date,acq_time,frp\n", "VIIRS_SNPP_NRT") == []


def test_invalid_firms_response_is_rejected():
    with pytest.raises(FirmsAPIError, match="rejected"):
        parse_csv("Invalid MAP_KEY", "VIIRS_SNPP_NRT")
    with pytest.raises(FirmsAPIError, match="VIIRS columns"):
        parse_csv("message\nnot a csv data set\n", "VIIRS_SNPP_NRT")


@pytest.mark.anyio
async def test_client_handles_empty_api_response(backend_env, monkeypatch):
    monkeypatch.setenv("FIRMS_MAP_KEY", "test-map-key")
    get_settings.cache_clear()
    settings = get_settings()
    async def handler(request):
        assert "/VIIRS_SNPP_NRT/world/1" in request.url.path
        return httpx.Response(200, text="latitude,longitude,acq_date,acq_time,frp\n")
    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as mock:
        body = await FirmsClient(settings, mock).fetch_csv("VIIRS_SNPP_NRT")
    assert parse_csv(body, "VIIRS_SNPP_NRT") == []


@pytest.mark.anyio
async def test_client_rejects_key_error_returned_as_csv(backend_env, monkeypatch):
    monkeypatch.setenv("FIRMS_MAP_KEY", "test-map-key")
    get_settings.cache_clear()
    settings = get_settings()
    async def handler(_request):
        return httpx.Response(200, text="Invalid MAP_KEY")
    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as mock:
        with pytest.raises(FirmsAPIError, match="rejected"):
            await FirmsClient(settings, mock).fetch_csv("VIIRS_SNPP_NRT")


@pytest.mark.anyio
async def test_client_reports_http_400_safely(backend_env, monkeypatch):
    secret = "test-map-key"
    monkeypatch.setenv("FIRMS_MAP_KEY", secret)
    get_settings.cache_clear()
    settings = get_settings()
    async def handler(_request):
        return httpx.Response(400, text=f"Invalid MAP_KEY: {secret}")
    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as mock:
        with pytest.raises(FirmsAPIError, match="rejected the MAP_KEY") as error:
            await FirmsClient(settings, mock).fetch_csv("VIIRS_SNPP_NRT")
    assert secret not in str(error.value)
