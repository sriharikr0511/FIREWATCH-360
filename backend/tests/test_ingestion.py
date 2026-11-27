import pytest

from app.config import get_settings
from app.database.repository import count_records, latest_run
from app.services.ingestion_service import IngestionBusy, IngestionService


class FakeClient:
    def __init__(self, settings, csv):
        self.csv = csv
    async def fetch_csv(self, _source):
        return self.csv


def test_ingestion_persists_raw_and_partitioned_data_and_deduplicates(backend_env, monkeypatch, sample_csv):
    monkeypatch.setenv("FIRMS_MAP_KEY", "test-map-key")
    monkeypatch.setenv("FIRMS_SOURCES", "VIIRS_SNPP_NRT")
    get_settings.cache_clear()
    from app.database.connection import initialize_database
    initialize_database()
    settings = get_settings()
    service = IngestionService(settings, client_factory=lambda cfg: FakeClient(cfg, sample_csv))

    import asyncio
    async def collect_twice():
        return await service.run_collection(), await service.run_collection()
    first, second = asyncio.run(collect_twice())
    assert first["inserted_count"] == 2
    assert first["existing_count"] == 0
    assert second["inserted_count"] == 0
    assert second["existing_count"] == 2
    assert count_records() == 2
    assert len(list(settings.raw_dir.rglob("*.csv"))) == 2
    parts = list(settings.landing_dir.rglob("part-*.csv"))
    assert len(parts) == 1
    assert len(parts[0].read_text(encoding="utf-8").splitlines()) == 3
    assert latest_run()["status"] == "success"


class RoutedClient:
    def __init__(self, responses):
        self.responses = responses
    async def fetch_csv(self, source):
        value = self.responses[source]
        if isinstance(value, Exception):
            raise value
        return value


def test_ingestion_classifies_records_empty_and_failure_without_masking_cause(backend_env, monkeypatch, sample_csv):
    monkeypatch.setenv("FIRMS_MAP_KEY", "test-map-key")
    monkeypatch.setenv("FIRMS_SOURCES", "VIIRS_SNPP_NRT,VIIRS_NOAA21_NRT")
    get_settings.cache_clear()
    from app.database.connection import initialize_database
    initialize_database()
    settings = get_settings()
    header_only = "latitude,longitude,acq_date,acq_time,frp\n"
    service = IngestionService(settings, client_factory=lambda cfg: RoutedClient({
        "VIIRS_SNPP_NRT": sample_csv,
        "VIIRS_NOAA21_NRT": RuntimeError("database is locked"),
    }))

    import asyncio
    result = asyncio.run(service.run_collection())
    assert result["status"] == "partial"
    by_source = {item["source"]: item for item in result["source_results"]}
    assert by_source["VIIRS_SNPP_NRT"]["status"] == "SUCCESS_WITH_RECORDS"
    assert by_source["VIIRS_NOAA21_NRT"]["status"] == "FAILED"
    assert "RuntimeError" in by_source["VIIRS_NOAA21_NRT"]["error"]
    assert "database is locked" in by_source["VIIRS_NOAA21_NRT"]["error"]
    assert latest_run()["source_results"] == result["source_results"]

    # An empty but valid NASA response is a success, never a failure.
    empty_service = IngestionService(settings, client_factory=lambda cfg: RoutedClient({
        "VIIRS_SNPP_NRT": header_only,
        "VIIRS_NOAA21_NRT": header_only,
    }))
    empty_result = asyncio.run(empty_service.run_collection())
    assert empty_result["status"] == "success"
    assert {item["status"] for item in empty_result["source_results"]} == {"SUCCESS_EMPTY"}
    assert empty_result["inserted_count"] == 0


def test_multiple_sources_can_write_the_same_acquisition_date_without_collision(backend_env, monkeypatch, sample_csv):
    """Regression for the real NOAA21 FileExistsError.

    Every source in a run shares one run ID. Partition files must therefore be
    source-specific or the second source with new rows for the same date aborts.
    """
    monkeypatch.setenv("FIRMS_MAP_KEY", "test-map-key")
    monkeypatch.setenv("FIRMS_SOURCES", "VIIRS_SNPP_NRT,VIIRS_NOAA20_NRT,VIIRS_NOAA21_NRT")
    get_settings.cache_clear()
    from app.database.connection import initialize_database
    initialize_database()
    settings = get_settings()
    service = IngestionService(settings, client_factory=lambda cfg: RoutedClient({
        "VIIRS_SNPP_NRT": sample_csv,
        "VIIRS_NOAA20_NRT": sample_csv,
        "VIIRS_NOAA21_NRT": sample_csv,
    }))

    import asyncio
    result = asyncio.run(service.run_collection())
    assert result["status"] == "success", result
    assert {item["status"] for item in result["source_results"]} == {"SUCCESS_WITH_RECORDS"}
    assert all(item["inserted"] == 2 for item in result["source_results"])
    parts = sorted(settings.landing_dir.rglob("part-*.csv"))
    assert len(parts) == 3
    assert len({part.name for part in parts}) == 3


def test_pipeline_collection_waits_for_an_existing_collection(backend_env, monkeypatch, sample_csv):
    import asyncio

    monkeypatch.setenv("FIRMS_MAP_KEY", "test-map-key")
    monkeypatch.setenv("FIRMS_SOURCES", "VIIRS_SNPP_NRT")
    get_settings.cache_clear()
    from app.database.connection import initialize_database
    initialize_database()
    settings = get_settings()
    service = IngestionService(settings, client_factory=lambda cfg: FakeClient(cfg, sample_csv))

    async def collect_after_current_run():
        await service._lock.acquire()
        try:
            with pytest.raises(IngestionBusy):
                await service.run_collection()
            task = asyncio.create_task(service.run_collection(wait_for_existing=True))
            await asyncio.sleep(0)
            assert not task.done()
        finally:
            service._lock.release()
        return await task

    result = asyncio.run(collect_after_current_run())
    assert result["status"] == "success"
    assert result["inserted_count"] == 2
