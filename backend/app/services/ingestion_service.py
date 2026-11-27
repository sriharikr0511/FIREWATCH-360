from __future__ import annotations

import asyncio
import csv
import logging
import sqlite3
import time
import uuid
from collections import defaultdict
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from app.config import Settings
from app.database.repository import create_run, finish_run, insert_detections
from app.services.firms_client import FirmsAPIError, FirmsClient, parse_csv
from app.services.security import safe_error_detail

logger = logging.getLogger(__name__)
LANDING_FIELDS = ("id", "latitude", "longitude", "brightness", "scan", "track", "acq_date", "acq_time", "acquired_at", "satellite", "instrument", "confidence", "version", "bright_ti5", "frp", "daynight", "source", "ingested_at")

# Per-source outcome vocabulary. SUCCESS_EMPTY is a *valid* NASA answer: the
# Area API can legitimately return a header-only CSV for a quiet source/window.
SUCCESS_WITH_RECORDS = "SUCCESS_WITH_RECORDS"
SUCCESS_EMPTY = "SUCCESS_EMPTY"
FAILED = "FAILED"


class IngestionBusy(RuntimeError):
    pass


def _insert_with_retry(records: list[dict[str, Any]], attempts: int = 3) -> tuple[int, int, list[dict[str, Any]]]:
    """Insert with retry on transient SQLite writer contention.

    Analytics requests can briefly hold a read snapshot while an ingestion
    transaction is committing. WAL mode usually handles this, but a retry makes
    a large multi-source collection resilient without hiding a real error.
    """
    for attempt in range(attempts):
        try:
            return insert_detections(records)
        except sqlite3.OperationalError as exc:
            if "locked" not in str(exc).lower() or attempt + 1 >= attempts:
                raise
            time.sleep(0.5 * (2 ** attempt))
    raise AssertionError("unreachable")


class IngestionService:
    def __init__(self, settings: Settings, client_factory: Any = FirmsClient):
        self.settings = settings
        self.client_factory = client_factory
        self._lock = asyncio.Lock()

    async def run_collection(self, *, wait_for_existing: bool = False) -> dict[str, Any]:
        if not self.settings.firms_map_key:
            raise FirmsAPIError("NASA MAP_KEY is not configured")
        if self._lock.locked() and not wait_for_existing:
            raise IngestionBusy("An ingestion run is already in progress")
        async with self._lock:
            started = datetime.now(timezone.utc)
            run_id = uuid.uuid4().hex
            create_run({"id": run_id, "started_at": started.isoformat(), "status": "running", "sources_requested": list(self.settings.firms_sources)})
            successful: list[str] = []
            source_results: list[dict[str, Any]] = []
            raw_files: list[str] = []
            inserted_total = existing_total = 0
            errors: list[str] = []
            client = self.client_factory(self.settings)
            for source in self.settings.firms_sources:
                raw_path: Path | None = None
                try:
                    raw = await client.fetch_csv(source)
                    ingested = datetime.now(timezone.utc)
                    raw_path = await asyncio.to_thread(self._write_raw, source, raw, ingested)
                    raw_files.append(str(raw_path))
                    records = await asyncio.to_thread(parse_csv, raw, source, ingested_at=ingested)
                    inserted, existing, new_records = await asyncio.to_thread(_insert_with_retry, records)
                    if new_records:
                        # A snapshot may be valid but contain only records already
                        # stored; there is then no new landing partition to write.
                        await asyncio.to_thread(self._write_partitioned, new_records, run_id, source)
                    inserted_total += inserted
                    existing_total += existing
                    outcome = SUCCESS_WITH_RECORDS if records else SUCCESS_EMPTY
                    successful.append(source)
                    source_results.append({
                        "source": source,
                        "status": outcome,
                        "records_returned": len(records),
                        "inserted": inserted,
                        "existing": existing,
                        "raw_file": str(raw_path),
                    })
                    logger.info(
                        "FIRMS source %s %s: records=%d inserted=%d existing=%d",
                        source, outcome, len(records), inserted, existing,
                    )
                except Exception as exc:  # noqa: BLE001 - every source is isolated
                    detail = safe_error_detail(exc, (self.settings.firms_map_key,))
                    errors.append(f"{source}: {detail}")
                    source_results.append({
                        "source": source,
                        "status": FAILED,
                        "records_returned": 0,
                        "inserted": 0,
                        "existing": 0,
                        "raw_file": str(raw_path) if raw_path else None,
                        "error": detail,
                    })
                    logger.error("FIRMS source %s %s: %s", source, FAILED, detail)
            finished = datetime.now(timezone.utc)
            status = "success" if not errors else ("partial" if successful else "failed")
            finish_run(
                run_id,
                finished_at=finished.isoformat(),
                status=status,
                sources_succeeded=successful,
                inserted_count=inserted_total,
                existing_count=existing_total,
                error="; ".join(errors) or None,
                source_results=source_results,
            )
            if not successful:
                raise FirmsAPIError("All configured FIRMS sources failed: " + "; ".join(errors))
            return {
                "run_id": run_id,
                "status": status,
                "started_at": started.isoformat(),
                "finished_at": finished.isoformat(),
                "sources_succeeded": successful,
                "source_results": source_results,
                "raw_input_files": raw_files,
                "inserted_count": inserted_total,
                "existing_count": existing_total,
                "errors": errors,
            }

    def _write_raw(self, source: str, text: str, timestamp: datetime) -> Path:
        folder = self.settings.raw_dir / f"source={source}"
        folder.mkdir(parents=True, exist_ok=True)
        stamp = timestamp.strftime("%Y%m%dT%H%M%S_%fZ")
        path = folder / f"firms_{stamp}.csv"
        with path.open("x", encoding="utf-8", newline="") as handle:
            handle.write(text.lstrip("\ufeff"))
        return path

    def _write_partitioned(self, records: list[dict[str, Any]], run_id: str, source: str) -> None:
        """Write new rows into a source-specific landing partition.

        The run ID is shared by every source in a collection, so a partition
        named only ``part-<run_id>.csv`` collides when two sources contribute
        new rows for the same acquisition date. That collision was the real
        cause of the intermittent VIIRS_NOAA21_NRT FileExistsError.
        """
        if not records:
            return
        grouped: dict[str, list[dict[str, Any]]] = defaultdict(list)
        for record in records:
            grouped[record["acq_date"]].append(record)
        for date, rows in grouped.items():
            folder = self.settings.landing_dir / f"acq_date={date}"
            folder.mkdir(parents=True, exist_ok=True)
            path = folder / f"part-{run_id}-{source}.csv"
            with path.open("x", encoding="utf-8", newline="") as handle:
                writer = csv.DictWriter(handle, fieldnames=LANDING_FIELDS, extrasaction="ignore")
                writer.writeheader()
                writer.writerows(rows)
