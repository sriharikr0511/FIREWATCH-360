from __future__ import annotations

import asyncio
import csv
import hashlib
import io
import logging
import re
from datetime import datetime, timezone
from typing import Any

import httpx

from app.config import Settings

logger = logging.getLogger(__name__)
AREA_API = "https://firms.modaps.eosdis.nasa.gov/api/area/csv/{key}/{source}/{area}/{days}"
SATELLITE_BY_SOURCE = {
    "VIIRS_SNPP_NRT": "Suomi-NPP",
    "VIIRS_NOAA20_NRT": "NOAA-20",
    "VIIRS_NOAA21_NRT": "NOAA-21",
}


class FirmsAPIError(RuntimeError):
    """Safe-to-log FIRMS error that never includes the request URL or MAP_KEY."""


def _optional_float(value: str | None) -> float | None:
    if value is None or value.strip() in ("", "NA", "N/A", "null"):
        return None
    try:
        number = float(value)
    except ValueError as exc:
        raise FirmsAPIError("FIRMS response contains a non-numeric measurement") from exc
    if number != number or abs(number) == float("inf"):
        raise FirmsAPIError("FIRMS response contains an invalid numeric measurement")
    return number


def _acquisition_time(value: str | None) -> str:
    if value is None:
        raise FirmsAPIError("FIRMS response is missing acquisition time")
    digits = re.sub(r"\D", "", value.strip().split(".")[0])
    if not digits:
        raise FirmsAPIError("FIRMS response contains an invalid acquisition time")
    digits = digits.zfill(4)[-4:]
    if int(digits[:2]) > 23 or int(digits[2:]) > 59:
        raise FirmsAPIError("FIRMS response contains an invalid acquisition time")
    return digits


def validate_csv_header(text: str) -> None:
    """Validate API error text and the small header row before storing a response."""
    if not text or not text.strip():
        return
    cleaned = text.lstrip("\ufeff").strip()
    if cleaned.lower().startswith(("invalid", "error", "unauthorized", "forbidden")):
        raise FirmsAPIError("NASA FIRMS rejected the request; check the MAP_KEY and source")
    headers = next(csv.reader(io.StringIO(cleaned)), None)
    if not headers:
        raise FirmsAPIError("NASA FIRMS returned CSV without a header")
    normalized_headers = {name.strip().lower() for name in headers if name}
    if not {"latitude", "longitude", "acq_date", "acq_time", "frp"}.issubset(normalized_headers):
        raise FirmsAPIError("NASA FIRMS CSV is missing required VIIRS columns")


def parse_csv(text: str, source: str, *, ingested_at: datetime | None = None) -> list[dict[str, Any]]:
    """Parse a VIIRS Area API CSV and normalize it without losing category semantics."""
    if not text or not text.strip():
        return []
    cleaned = text.lstrip("\ufeff").strip()
    validate_csv_header(cleaned)
    reader = csv.DictReader(io.StringIO(cleaned))
    rows = list(reader)

    timestamp = ingested_at or datetime.now(timezone.utc)
    timestamp = timestamp.astimezone(timezone.utc)
    normalized: list[dict[str, Any]] = []
    for row in rows:
        values = {(key or "").strip().lower(): (value or "").strip() for key, value in row.items()}
        try:
            latitude = float(values["latitude"])
            longitude = float(values["longitude"])
            date = datetime.strptime(values["acq_date"], "%Y-%m-%d").date().isoformat()
            time = _acquisition_time(values.get("acq_time"))
        except (KeyError, ValueError) as exc:
            raise FirmsAPIError("NASA FIRMS returned a row with invalid coordinates or timestamp") from exc
        if not (-90 <= latitude <= 90 and -180 <= longitude <= 180):
            raise FirmsAPIError("NASA FIRMS returned out-of-range coordinates")
        acquired = datetime.strptime(f"{date} {time}", "%Y-%m-%d %H%M").replace(tzinfo=timezone.utc)
        confidence_raw = values.get("confidence", "").strip().lower()
        confidence = {"l": "low", "n": "nominal", "h": "high"}.get(confidence_raw, confidence_raw or "unclassified")
        frp = _optional_float(values.get("frp"))
        if frp is None:
            raise FirmsAPIError("NASA FIRMS returned a row without FRP")
        brightness = _optional_float(values.get("bright_ti4") or values.get("brightness"))
        scan = _optional_float(values.get("scan"))
        track = _optional_float(values.get("track"))
        bright_ti5 = _optional_float(values.get("bright_ti5"))
        satellite = SATELLITE_BY_SOURCE.get(source, values.get("satellite", source))
        instrument = values.get("instrument", "VIIRS") or "VIIRS"
        version = values.get("version", "")
        daynight = values.get("daynight", "").upper()
        if daynight not in ("D", "N"):
            raise FirmsAPIError("NASA FIRMS returned an invalid day/night flag")
        identity = "|".join((source, f"{latitude:.5f}", f"{longitude:.5f}", date, time, satellite, instrument))
        detection_id = hashlib.sha256(identity.encode("utf-8")).hexdigest()
        normalized.append({
            "id": detection_id, "latitude": latitude, "longitude": longitude,
            "brightness": brightness, "scan": scan, "track": track,
            "acq_date": date, "acq_time": time, "acquired_at": acquired.isoformat(),
            "satellite": satellite, "instrument": instrument, "confidence": confidence,
            "version": version, "bright_ti5": bright_ti5, "frp": frp,
            "daynight": daynight, "source": source, "ingested_at": timestamp.isoformat(),
        })
    return normalized


class FirmsClient:
    def __init__(self, settings: Settings, client: httpx.AsyncClient | None = None):
        self.settings = settings
        self._provided_client = client

    async def fetch_csv(self, source: str) -> str:
        if not self.settings.firms_map_key:
            raise FirmsAPIError("FIRMS_MAP_KEY is not configured")
        if source not in self.settings.firms_sources:
            raise FirmsAPIError("Requested source is not enabled in configuration")
        url = AREA_API.format(key=self.settings.firms_map_key, source=source, area=self.settings.firms_area, days=self.settings.firms_day_range)
        owns_client = self._provided_client is None
        client = self._provided_client or httpx.AsyncClient(timeout=self.settings.firms_timeout_seconds, follow_redirects=True)
        try:
            for attempt in range(self.settings.firms_max_retries):
                try:
                    response = await client.get(url, headers={"Accept": "text/csv"})
                except httpx.TimeoutException as exc:
                    if attempt + 1 >= self.settings.firms_max_retries:
                        raise FirmsAPIError("NASA FIRMS request timed out") from exc
                    await asyncio.sleep(min(2 ** attempt, 8))
                    continue
                except httpx.HTTPError as exc:
                    # Connection resets, incomplete reads and protocol errors are
                    # transient; retry them instead of reporting an opaque
                    # "unexpected collection error". The exception text is never
                    # propagated verbatim because it may include the request URL.
                    if attempt + 1 >= self.settings.firms_max_retries:
                        raise FirmsAPIError(
                            f"NASA FIRMS connection failed ({type(exc).__name__})"
                        ) from exc
                    await asyncio.sleep(min(2 ** attempt, 8))
                    continue
                if response.status_code in (401, 403):
                    raise FirmsAPIError("NASA FIRMS rejected the MAP_KEY")
                if response.status_code == 429:
                    if attempt + 1 >= self.settings.firms_max_retries:
                        raise FirmsAPIError("NASA FIRMS rate limit reached")
                    delay = response.headers.get("Retry-After", "")
                    try:
                        seconds = min(max(float(delay), 1), 30)
                    except ValueError:
                        seconds = min(2 ** attempt, 8)
                    await asyncio.sleep(seconds)
                    continue
                if response.status_code >= 500:
                    if attempt + 1 >= self.settings.firms_max_retries:
                        raise FirmsAPIError(f"NASA FIRMS server error ({response.status_code})")
                    await asyncio.sleep(min(2 ** attempt, 8))
                    continue
                if response.status_code >= 400:
                    body = response.text.lower()
                    if "map_key" in body or "map key" in body or "invalid key" in body or "unauthorized" in body:
                        raise FirmsAPIError("NASA FIRMS rejected the MAP_KEY; verify the current key in backend/.env")
                    if "source" in body:
                        raise FirmsAPIError(f"NASA FIRMS rejected source {source}; verify the configured source name")
                    if response.status_code == 400:
                        raise FirmsAPIError("NASA FIRMS returned HTTP 400; verify MAP_KEY, area, and day range")
                    raise FirmsAPIError(f"NASA FIRMS request failed ({response.status_code})")
                body = response.text
                validate_csv_header(body)
                return body
            raise FirmsAPIError("NASA FIRMS request failed after retries")
        finally:
            if owns_client:
                await client.aclose()

