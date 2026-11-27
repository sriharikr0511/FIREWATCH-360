from __future__ import annotations

from datetime import datetime, timezone

import pytest
@pytest.fixture
def anyio_backend():
    return "asyncio"


@pytest.fixture
def backend_env(tmp_path, monkeypatch):
    monkeypatch.setenv("FIRMS_MAP_KEY", "")
    monkeypatch.setenv("FIRMS_SOURCES", "VIIRS_SNPP_NRT,VIIRS_NOAA20_NRT,VIIRS_NOAA21_NRT")
    monkeypatch.setenv("DATABASE_URL", f"sqlite:///{(tmp_path / 'firewatch.db').as_posix()}")
    monkeypatch.setenv("FIREWATCH_DATA_DIR", str(tmp_path / "data"))
    from app.config import get_settings
    get_settings.cache_clear()
    from app.database.connection import initialize_database
    initialize_database()
    yield tmp_path
    get_settings.cache_clear()


@pytest.fixture
def backend_app(backend_env):
    from app.main import app
    return app


@pytest.fixture
def sample_csv():
    date = datetime.now(timezone.utc).strftime("%Y-%m-%d")
    return f"latitude,longitude,bright_ti4,scan,track,acq_date,acq_time,satellite,instrument,confidence,version,bright_ti5,frp,daynight\n22.4,78.2,340.1,0.4,0.6,{date},0915,N,VIIRS,h,2.0N,290.3,110.5,D\n21.8,79.1,320.2,0.5,0.7,{date},1015,N,VIIRS,n,2.0N,288.1,22.0,N\n"
