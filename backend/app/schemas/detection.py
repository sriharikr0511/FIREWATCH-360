from datetime import datetime
from pydantic import BaseModel, ConfigDict


class DetectionResponse(BaseModel):
    model_config = ConfigDict(from_attributes=True)
    id: str
    latitude: float
    longitude: float
    brightness: float | None
    scan: float | None
    track: float | None
    acq_date: str
    acq_time: str
    acquired_at: datetime
    satellite: str
    instrument: str
    confidence: str
    version: str
    bright_ti5: float | None
    frp: float
    daynight: str
    source: str
    ingested_at: datetime
