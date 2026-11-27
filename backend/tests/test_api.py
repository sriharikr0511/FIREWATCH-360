import httpx
import pytest

from app.database.repository import insert_detections
from app.services.firms_client import parse_csv


@pytest.mark.anyio
async def test_health_and_empty_endpoints(backend_app):
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=backend_app), base_url="http://127.0.0.1") as client:
        assert (await client.get("/api/health")).json()["status"] == "healthy"
        assert (await client.get("/api/v1/detections")).json() == []
        assert (await client.get("/api/v1/summary")).json()["total_detections"] == 0
        assert len((await client.get("/api/v1/analytics/hourly")).json()) == 24
        assert (await client.get("/api/v1/analytics/day-night")).json() == {"day": 0, "night": 0}
        assert (await client.get("/api/v1/system/status")).json()["nasa_api_connection_status"] == "not_configured"


@pytest.mark.anyio
async def test_detection_filters_summary_and_analytics(backend_app, sample_csv):
    records = parse_csv(sample_csv, "VIIRS_NOAA20_NRT")
    assert insert_detections(records)[:2] == (2, 0)
    assert insert_detections(records)[:2] == (0, 2)

    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=backend_app), base_url="http://127.0.0.1") as client:
        response = await client.get("/api/v1/detections", params={"scope": "india", "source": "VIIRS_NOAA20_NRT", "confidence": "high"})
        assert response.status_code == 200
        assert len(response.json()) == 1
        assert response.json()[0]["confidence"] == "high"
        assert response.json()[0]["satellite"] == "NOAA-20"

        summary = (await client.get("/api/v1/summary")).json()
        assert summary["total_detections"] == 2
        assert summary["high_confidence_detections"] == 1
        assert summary["maximum_frp"] == 110.5
        assert summary["average_frp"] == 66.25

        frp = (await client.get("/api/v1/analytics/frp")).json()
        assert [item["detections"] for item in frp] == [0, 1, 0, 1]
        assert (await client.get("/api/v1/analytics/day-night")).json() == {"day": 1, "night": 1}
        assert (await client.get("/api/v1/analytics/satellites")).json()[0]["source"] == "VIIRS_NOAA20_NRT"
        region = (await client.get("/api/v1/analytics/regions")).json()
        assert region[0]["grid_cell"].startswith(("lat=+21,lon=+079", "lat=+22,lon=+078"))


@pytest.mark.anyio
async def test_invalid_query_values_are_rejected(backend_app):
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=backend_app), base_url="http://127.0.0.1") as client:
        assert (await client.get("/api/v1/detections", params={"hours": 48})).status_code == 422
        assert (await client.get("/api/v1/detections", params={"source": "MODIS_NRT"})).status_code == 422
        assert (await client.get("/api/v1/summary", params={"scope": "moon"})).status_code == 422


@pytest.mark.anyio
async def test_manual_ingestion_requires_configured_key(backend_app):
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=backend_app), base_url="http://127.0.0.1") as client:
        response = await client.post("/api/v1/ingestion/run")
        assert response.status_code == 503


@pytest.mark.anyio
async def test_confidence_distribution_stable_for_subset_and_filter_independent(backend_app, sample_csv):
    """Regression for KeyError: 'nominal' / 'high' when a category is absent.

    The distribution is an overall mix: applying a confidence filter narrows the
    detection list and other analytics, but must not collapse this chart.
    """
    records = parse_csv(sample_csv, "VIIRS_NOAA20_NRT")  # one high, one nominal
    assert insert_detections(records)[:2] == (2, 0)

    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=backend_app), base_url="http://127.0.0.1") as client:
        overall = (await client.get("/api/v1/analytics/confidence")).json()
        assert overall == [
            {"confidence": "high", "detections": 1},
            {"confidence": "nominal", "detections": 1},
            {"confidence": "low", "detections": 0},
        ]
        for filter_value in ("high", "h", "nominal", "n", "low", "l"):
            response = await client.get("/api/v1/analytics/confidence", params={"confidence": filter_value})
            assert response.status_code == 200
            assert response.json() == overall
        # The detection list still honours the filter.
        assert len((await client.get("/api/v1/detections", params={"confidence": "h"})).json()) == 1


@pytest.mark.anyio
async def test_confidence_distribution_empty_dataset_returns_all_categories(backend_app):
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=backend_app), base_url="http://127.0.0.1") as client:
        assert (await client.get("/api/v1/analytics/confidence")).json() == [
            {"confidence": "high", "detections": 0},
            {"confidence": "nominal", "detections": 0},
            {"confidence": "low", "detections": 0},
        ]


@pytest.mark.anyio
async def test_all_frontend_analytics_contracts_accept_valid_and_reject_invalid(backend_app, sample_csv):
    insert_detections(parse_csv(sample_csv, "VIIRS_NOAA20_NRT"))
    valid = {"scope": "global", "hours": "24", "source": "VIIRS_NOAA20_NRT", "confidence": "high", "min_frp": "1", "daynight": "D"}
    endpoints = [
        "/api/v1/detections", "/api/v1/summary", "/api/v1/analytics/summary", "/api/v1/analytics/hourly",
        "/api/v1/analytics/daily", "/api/v1/analytics/frp", "/api/v1/analytics/confidence",
        "/api/v1/analytics/day-night", "/api/v1/analytics/satellites", "/api/v1/analytics/regions",
    ]
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=backend_app), base_url="http://127.0.0.1") as client:
        for endpoint in endpoints:
            assert (await client.get(endpoint, params=valid)).status_code == 200, endpoint
            assert (await client.get(endpoint, params={**valid, "hours": "48"})).status_code == 422, endpoint
            assert (await client.get(endpoint, params={**valid, "source": "MODIS_NRT"})).status_code == 422, endpoint
            assert (await client.get(endpoint, params={**valid, "confidence": "certain"})).status_code == 422, endpoint
            assert (await client.get(endpoint, params={**valid, "min_frp": "-1"})).status_code == 422, endpoint
        assert (await client.get("/api/v1/detections", params={**valid, "daynight": "X"})).status_code == 422
        assert (await client.get("/api/v1/detections", params={**valid, "limit": "0"})).status_code == 422
        assert (await client.get("/api/v1/analytics/regions", params={**valid, "limit": "6"})).status_code == 422
