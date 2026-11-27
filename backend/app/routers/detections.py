from typing import Literal

from fastapi import APIRouter, HTTPException, Query

from app.config import SUPPORTED_SOURCES
from app.database.repository import query_detections
from app.schemas.detection import DetectionResponse

router = APIRouter(tags=["detections"])


@router.get("/api/v1/detections", response_model=list[DetectionResponse])
def detections(scope: Literal["global", "india"] = "global", hours: int = 24, source: str | None = None, confidence: str | None = None, min_frp: float | None = Query(default=None, ge=0), limit: int = Query(default=5000, ge=1, le=50000), daynight: Literal["D", "N"] | None = None):
    if hours not in {24, 168, 720}:
        raise HTTPException(status_code=422, detail="hours must be 24, 168, or 720")
    if source and source not in SUPPORTED_SOURCES:
        raise HTTPException(status_code=422, detail="Unsupported source")
    if confidence and confidence.strip().lower() not in {"l", "n", "h", "low", "nominal", "high"}:
        raise HTTPException(status_code=422, detail="Confidence must be low, nominal, high (or l, n, h)")
    return [item.as_dict() for item in query_detections(hours=hours, scope=scope, source=source, confidence=confidence, min_frp=min_frp, daynight=daynight, limit=limit)]
