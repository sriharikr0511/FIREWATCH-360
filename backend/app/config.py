from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path
from functools import lru_cache

from dotenv import load_dotenv

BACKEND_ROOT = Path(__file__).resolve().parents[1]
load_dotenv(BACKEND_ROOT / ".env")

SUPPORTED_SOURCES = ("VIIRS_SNPP_NRT", "VIIRS_NOAA20_NRT", "VIIRS_NOAA21_NRT")


def _path_from_url(url: str) -> Path:
    if not url.startswith("sqlite:///"):
        raise ValueError("DATABASE_URL must use SQLite (sqlite:///path/to/file.db)")
    raw_path = url[len("sqlite:///"):]
    path = Path(raw_path)
    return path if path.is_absolute() else (BACKEND_ROOT / path).resolve()


@dataclass(frozen=True)
class Settings:
    firms_map_key: str
    firms_sources: tuple[str, ...]
    firms_area: str
    firms_day_range: int
    poll_interval_minutes: int
    database_url: str
    database_path: Path
    data_dir: Path
    firms_timeout_seconds: float
    firms_max_retries: int
    manual_cooldown_minutes: int
    ingestion_trigger_token: str
    frontend_origins: tuple[str, ...]

    @property
    def raw_dir(self) -> Path:
        return self.data_dir / "raw" / "firms"

    @property
    def landing_dir(self) -> Path:
        return self.data_dir / "landing" / "firms"


@lru_cache(maxsize=1)
def get_settings() -> Settings:
    db_url = os.getenv("DATABASE_URL", "sqlite:///./data/firewatch.db")
    data_value = Path(os.getenv("FIREWATCH_DATA_DIR", "./data"))
    data_dir = data_value if data_value.is_absolute() else (BACKEND_ROOT / data_value).resolve()
    requested = tuple(s.strip() for s in os.getenv("FIRMS_SOURCES", ",".join(SUPPORTED_SOURCES)).split(",") if s.strip())
    invalid = set(requested) - set(SUPPORTED_SOURCES)
    if invalid:
        raise ValueError(f"Unsupported FIRMS source(s): {', '.join(sorted(invalid))}")
    day_range = int(os.getenv("FIRMS_DAY_RANGE", "1"))
    if not 1 <= day_range <= 5:
        raise ValueError("FIRMS_DAY_RANGE must be between 1 and 5")
    return Settings(
        firms_map_key=os.getenv("FIRMS_MAP_KEY", "").strip(),
        firms_sources=requested or SUPPORTED_SOURCES,
        firms_area=os.getenv("FIRMS_AREA", "world").strip() or "world",
        firms_day_range=day_range,
        poll_interval_minutes=max(1, int(os.getenv("FIRMS_POLL_INTERVAL_MINUTES", "60"))),
        database_url=db_url,
        database_path=_path_from_url(db_url),
        data_dir=data_dir,
        firms_timeout_seconds=max(1.0, float(os.getenv("FIRMS_TIMEOUT_SECONDS", "30"))),
        firms_max_retries=max(1, int(os.getenv("FIRMS_MAX_RETRIES", "3"))),
        manual_cooldown_minutes=max(1, int(os.getenv("INGESTION_MANUAL_COOLDOWN_MINUTES", "10"))),
        ingestion_trigger_token=os.getenv("INGESTION_TRIGGER_TOKEN", "").strip(),
        frontend_origins=tuple(
            origin.strip()
            for origin in os.getenv(
                "FIREWATCH_FRONTEND_ORIGINS", "http://localhost:8899,http://127.0.0.1:8899"
            ).split(",")
            if origin.strip()
        ),
    )
