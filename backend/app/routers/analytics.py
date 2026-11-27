from typing import Literal

from fastapi import APIRouter, HTTPException, Query

from app.config import SUPPORTED_SOURCES
from app.database.repository import grouped_counts, normalize_confidence, region_counts, satellite_counts, summary_stats

router = APIRouter(prefix="/api/v1/analytics", tags=["analytics"])
Scope = Literal["global", "india"]
DayNight = Literal["D", "N"] | None
CONFIDENCE_ALIASES = {"l", "n", "h", "low", "nominal", "high"}


def validate_filters(hours: int, scope: str, source: str | None, confidence: str | None):
    if hours not in {24, 168, 720}:
        raise HTTPException(status_code=422, detail="hours must be 24, 168, or 720")
    if scope not in {"global", "india"}:
        raise HTTPException(status_code=422, detail="scope must be global or india")
    if source and source not in SUPPORTED_SOURCES:
        raise HTTPException(status_code=422, detail="Unsupported source")
    if confidence and confidence.strip().lower() not in CONFIDENCE_ALIASES:
        raise HTTPException(status_code=422, detail="Confidence must be low, nominal, high (or l, n, h)")
@router.get("/daily")
def daily(hours: int = 168, scope: Scope = "global", source: str | None = None, confidence: str | None = None, min_frp: float | None = Query(default=None, ge=0), daynight: DayNight = None):
    validate_filters(hours, scope, source, confidence)
    return [{"date": item["bucket"], "detections": item["detections"]} for item in grouped_counts("date", hours=hours, scope=scope, source=source, confidence=confidence, min_frp=min_frp, daynight=daynight)]


@router.get("/summary")
def summary(hours: int = 24, scope: Scope = "global", source: str | None = None, confidence: str | None = None, min_frp: float | None = Query(default=None, ge=0), daynight: DayNight = None):
    validate_filters(hours, scope, source, confidence)
    return summary_stats(hours, scope, source, confidence, min_frp, daynight)


@router.get("/hourly")
def hourly(hours: int = 24, scope: Scope = "global", source: str | None = None, confidence: str | None = None, min_frp: float | None = Query(default=None, ge=0), daynight: DayNight = None):
    validate_filters(hours, scope, source, confidence)
    counts = {int(item["bucket"]): item["detections"] for item in grouped_counts("hour", hours=hours, scope=scope, source=source, confidence=confidence, min_frp=min_frp, daynight=daynight)}
    return [{"hour": f"{hour:02d}:00", "detections": counts.get(hour, 0)} for hour in range(24)]


@router.get("/satellites")
def satellites(hours: int = 24, scope: Scope = "global", source: str | None = None, confidence: str | None = None, min_frp: float | None = Query(default=None, ge=0), daynight: DayNight = None):
    validate_filters(hours, scope, source, confidence)
    return satellite_counts(hours=hours, scope=scope, source=source, confidence=confidence, min_frp=min_frp, daynight=daynight)


@router.get("/frp")
def frp(hours: int = 24, scope: Scope = "global", source: str | None = None, confidence: str | None = None, min_frp: float | None = Query(default=None, ge=0), daynight: DayNight = None):
    bands = [("0–20 MW", 0, 20), ("20–50 MW", 20, 50), ("50–100 MW", 50, 100), ("100+ MW", 100, float("inf"))]
    validate_filters(hours, scope, source, confidence)
    counts = {item["bucket"]: item["detections"] for item in grouped_counts("frp", hours=hours, scope=scope, source=source, confidence=confidence, min_frp=min_frp, daynight=daynight)}
    return [{"band": label, "detections": counts.get(index, 0)} for index, (label, _, _) in enumerate(bands)]


@router.get("/confidence")
def confidence_distribution(
    hours: int = 24,
    scope: Scope = "global",
    source: str | None = None,
    confidence: str | None = None,
    min_frp: float | None = Query(default=None, ge=0),
    daynight: DayNight = None
):
    """Return the confidence mix for the active scope/date/source window.

    Product semantics: the confidence distribution is an *overall* distribution.
    It deliberately ignores the `confidence` filter (which still narrows the
    detection list and every other analytic). A filtered distribution would
    collapse to a single non-zero bar and hide the mix operators need to see.
    Scope, date range, satellite source, minimum FRP and illumination filters
    are still respected. All three categories are always present, so the
    response schema is stable even when the dataset contains one category.
    """
    validate_filters(hours, scope, source, confidence)

    normalized_counts = {"high": 0, "nominal": 0, "low": 0}
    grouped = grouped_counts(
        "confidence",
        hours=hours,
        scope=scope,
        source=source,
        confidence=None,
        min_frp=min_frp,
        daynight=daynight,
    )
    for item in grouped:
        category = normalize_confidence(item.get("bucket"))
        if category in normalized_counts:
            # Defensive: never emit a negative or non-integer count.
            normalized_counts[category] += max(int(item.get("detections") or 0), 0)

    return [{"confidence": category, "detections": normalized_counts[category]} for category in ("high", "nominal", "low")]



@router.get("/day-night")
def day_night(hours: int = 24, scope: Scope = "global", source: str | None = None, confidence: str | None = None, min_frp: float | None = Query(default=None, ge=0), daynight: DayNight = None):
    validate_filters(hours, scope, source, confidence)
    counts = {item["bucket"]: item["detections"] for item in grouped_counts("daynight", hours=hours, scope=scope, source=source, confidence=confidence, min_frp=min_frp, daynight=daynight)}
    return {"day": counts.get("D", 0), "night": counts.get("N", 0)}


@router.get("/regions")
def regions(hours: int = 24, scope: Scope = "global", limit: int = Query(default=5, ge=1, le=5), source: str | None = None, confidence: str | None = None, min_frp: float | None = Query(default=None, ge=0), daynight: DayNight = None):
    validate_filters(hours, scope, source, confidence)
    cells = region_counts(hours=hours, scope=scope, source=source, confidence=confidence, min_frp=min_frp, daynight=daynight, limit=limit)
    return [{"grid_cell": f"lat={item['latitude_cell']:+03d},lon={item['longitude_cell']:+04d}", **item} for item in cells]
