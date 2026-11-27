"""Stable schemas and pure helpers for the Pig-to-Spark contract."""
from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timezone
import math
import re
from statistics import fmean, pstdev

PIG_COLUMNS = (
    "id", "latitude", "longitude", "brightness", "scan", "track", "acq_date", "acq_time",
    "acquired_at", "satellite", "instrument", "confidence", "version", "bright_ti5",
    "frp_mw", "daynight", "source", "ingested_at",
)
PIG_SCHEMA_VERSION = "firewatch-pig-clean-v1"
ANOMALY_BASELINE_DAYS = 7
ANOMALY_SIGMA = 3.0

@dataclass(frozen=True)
class QualityMetrics:
    input_record_count: int
    valid_record_count: int
    invalid_record_count: int
    invalid_coordinate_count: int
    missing_frp_count: int
    missing_confidence_count: int
    duplicate_record_count: int

    def as_dict(self) -> dict[str, int]:
        return {key: int(value) for key, value in self.__dict__.items()}

def validate_pig_columns(columns: list[str] | tuple[str, ...]) -> None:
    if tuple(columns) != PIG_COLUMNS:
        raise ValueError(f"Expected {PIG_SCHEMA_VERSION} columns in this order: {', '.join(PIG_COLUMNS)}")

def parse_coordinate(latitude: object, longitude: object) -> tuple[float, float] | None:
    try:
        lat, lon = float(latitude), float(longitude)
    except (TypeError, ValueError):
        return None
    if not math.isfinite(lat) or not math.isfinite(lon) or not (-90 <= lat <= 90 and -180 <= lon <= 180):
        return None
    return lat, lon

def parse_acquisition_utc(acq_date: object, acq_time: object) -> datetime | None:
    date_text, time_text = str(acq_date or "").strip(), re.sub(r"\D", "", str(acq_time or "").strip())
    if not date_text or not time_text or len(time_text) > 4:
        return None
    try:
        day = datetime.strptime(date_text, "%Y-%m-%d").date()
        hhmm = time_text.zfill(4)
        hour, minute = int(hhmm[:2]), int(hhmm[2:])
        if hour > 23 or minute > 59:
            return None
        return datetime(day.year, day.month, day.day, hour, minute, tzinfo=timezone.utc)
    except ValueError:
        return None

def grid_origin(value: float, resolution: float = 1.0) -> float:
    if not math.isfinite(resolution) or resolution <= 0:
        raise ValueError("grid resolution must be a positive finite number")
    return math.floor(value / resolution) * resolution

def grid_identifier(latitude: float, longitude: float, resolution: float = 1.0) -> tuple[float, float, str]:
    lat, lon = grid_origin(latitude, resolution), grid_origin(longitude, resolution)
    return lat, lon, f"{lat:.6f}:{lon:.6f}"

def classify_anomaly(current_count: int, previous_calendar_days: list[int], minimum_count: int = 5) -> dict[str, float | int | str | None]:
    history = [int(x) for x in previous_calendar_days]
    n = len(history)
    if n < ANOMALY_BASELINE_DAYS:
        return {"status": "INSUFFICIENT BASELINE", "baseline_days": n, "historical_mean": fmean(history) if history else None, "historical_stddev": pstdev(history) if history else None, "z_score": None}
    mean, stddev = fmean(history), pstdev(history)
    z_score = (current_count - mean) / stddev if stddev > 0 else (0.0 if current_count == mean else None)
    unusual = current_count >= minimum_count and current_count > mean + ANOMALY_SIGMA * stddev
    return {"status": "UNUSUAL ACTIVITY" if unusual else "NORMAL ACTIVITY", "baseline_days": n, "historical_mean": mean, "historical_stddev": stddev, "z_score": z_score}

def activity_category(percentile_rank: float) -> str:
    if percentile_rank < 1/3: return "LOW ACTIVITY"
    if percentile_rank < 2/3: return "MODERATE ACTIVITY"
    return "HIGH ACTIVITY"
