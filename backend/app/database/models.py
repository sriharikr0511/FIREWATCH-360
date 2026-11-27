from __future__ import annotations

from dataclasses import dataclass


@dataclass(frozen=True)
class Detection:
    id: str
    latitude: float
    longitude: float
    brightness: float | None
    scan: float | None
    track: float | None
    acq_date: str
    acq_time: str
    acquired_at: str
    satellite: str
    instrument: str
    confidence: str
    version: str
    bright_ti5: float | None
    frp: float
    daynight: str
    source: str
    ingested_at: str

    def as_dict(self) -> dict[str, object]:
        return vars(self).copy()
