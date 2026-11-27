from __future__ import annotations

import json
from datetime import datetime, timedelta, timezone
from typing import Any

from app.database.connection import connect
from app.database.models import Detection

DETECTION_COLUMNS = ("id", "latitude", "longitude", "brightness", "scan", "track", "acq_date", "acq_time", "acquired_at", "satellite", "instrument", "confidence", "version", "bright_ti5", "frp", "daynight", "source", "ingested_at")

# Older FIRMS snapshots stored the categorical shorthand (h/n/l). Normalise both
# representations in SQL so filters, summaries and charts agree regardless of age.
NORMALIZED_CONFIDENCE = "CASE LOWER(confidence) WHEN 'h' THEN 'high' WHEN 'n' THEN 'nominal' WHEN 'l' THEN 'low' ELSE LOWER(confidence) END"
CONFIDENCE_ALIASES = {"h": "high", "n": "nominal", "l": "low", "high": "high", "nominal": "nominal", "low": "low"}


def normalize_confidence(value: str | None) -> str | None:
    if value is None:
        return None
    return CONFIDENCE_ALIASES.get(value.strip().lower(), value.strip().lower())


def insert_detections(records: list[dict[str, Any]]) -> tuple[int, int, list[dict[str, Any]]]:
    if not records:
        return 0, 0, []
    placeholders = ",".join("?" for _ in DETECTION_COLUMNS)
    sql = f"INSERT OR IGNORE INTO detections ({','.join(DETECTION_COLUMNS)}) VALUES ({placeholders})"
    inserted = 0
    newly_inserted: list[dict[str, Any]] = []
    with connect() as conn:
        for record in records:
            cursor = conn.execute(sql, tuple(record.get(col) for col in DETECTION_COLUMNS))
            inserted += cursor.rowcount
            if cursor.rowcount:
                newly_inserted.append(record)
    return inserted, len(records) - inserted, newly_inserted


def create_run(run: dict[str, Any]) -> None:
    with connect() as conn:
        conn.execute("INSERT INTO ingestion_runs (id, started_at, finished_at, status, sources_requested, sources_succeeded, inserted_count, existing_count, source_results, error) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)", (
            run["id"], run["started_at"], run.get("finished_at"), run["status"], json.dumps(run["sources_requested"]), json.dumps(run.get("sources_succeeded", [])), run.get("inserted_count", 0), run.get("existing_count", 0), json.dumps(run.get("source_results", [])), run.get("error"),
        ))


def finish_run(run_id: str, *, finished_at: str, status: str, sources_succeeded: list[str], inserted_count: int, existing_count: int, error: str | None = None, source_results: list[dict[str, Any]] | None = None) -> None:
    with connect() as conn:
        conn.execute("UPDATE ingestion_runs SET finished_at=?, status=?, sources_succeeded=?, inserted_count=?, existing_count=?, source_results=?, error=? WHERE id=?", (finished_at, status, json.dumps(sources_succeeded), inserted_count, existing_count, json.dumps(source_results or []), error, run_id))


def _detection(row: Any) -> Detection:
    return Detection(**dict(row))


def _where_clause(*, hours: int | None = None, scope: str = "global", source: str | None = None, confidence: str | None = None, min_frp: float | None = None, daynight: str | None = None) -> tuple[str, list[Any]]:
    clauses: list[str] = []
    params: list[Any] = []
    if hours is not None:
        cutoff = (datetime.now(timezone.utc) - timedelta(hours=hours)).isoformat()
        clauses.append("acquired_at >= ?")
        params.append(cutoff)
    if scope == "india":
        clauses.extend(("latitude BETWEEN 6.5 AND 37.5", "longitude BETWEEN 68.0 AND 97.5"))
    if source:
        clauses.append("source = ?")
        params.append(source)
    if confidence:
        clauses.append(f"{NORMALIZED_CONFIDENCE} = ?")
        params.append(normalize_confidence(confidence))
    if min_frp is not None:
        clauses.append("frp >= ?")
        params.append(min_frp)
    if daynight:
        clauses.append("daynight = ?")
        params.append(daynight.upper())
    where = " WHERE " + " AND ".join(clauses) if clauses else ""
    return where, params


def query_detections(*, hours: int | None = None, scope: str = "global", source: str | None = None, confidence: str | None = None, min_frp: float | None = None, daynight: str | None = None, limit: int | None = None) -> list[Detection]:
    where, params = _where_clause(hours=hours, scope=scope, source=source, confidence=confidence, min_frp=min_frp, daynight=daynight)
    sql = f"SELECT {','.join(DETECTION_COLUMNS)} FROM detections{where} ORDER BY acquired_at DESC"
    if limit is not None:
        sql += " LIMIT ?"
        params.append(limit)
    with connect() as conn:
        return [_detection(row) for row in conn.execute(sql, params).fetchall()]


GROUP_EXPRESSIONS = {
    "hour": "substr(acquired_at, 12, 2)",
    "date": "acq_date",
    "confidence": NORMALIZED_CONFIDENCE,
    "daynight": "daynight",
    "frp": "CASE WHEN frp < 20 THEN 0 WHEN frp < 50 THEN 1 WHEN frp < 100 THEN 2 ELSE 3 END",
}


def grouped_counts(dimension: str, *, hours: int, scope: str = "global", source: str | None = None, confidence: str | None = None, min_frp: float | None = None, daynight: str | None = None) -> list[dict[str, Any]]:
    expression = GROUP_EXPRESSIONS[dimension]
    where, params = _where_clause(hours=hours, scope=scope, source=source, confidence=confidence, min_frp=min_frp, daynight=daynight)
    with connect() as conn:
        rows = conn.execute(f"SELECT {expression} AS bucket, COUNT(*) AS detections FROM detections{where} GROUP BY bucket ORDER BY bucket", params).fetchall()
    return [dict(row) for row in rows]


def satellite_counts(*, hours: int, scope: str = "global", source: str | None = None, confidence: str | None = None, min_frp: float | None = None, daynight: str | None = None) -> list[dict[str, Any]]:
    where, params = _where_clause(hours=hours, scope=scope, source=source, confidence=confidence, min_frp=min_frp, daynight=daynight)
    with connect() as conn:
        rows = conn.execute(f"SELECT source, satellite, COUNT(*) AS detections FROM detections{where} GROUP BY source, satellite ORDER BY source, satellite", params).fetchall()
    return [dict(row) for row in rows]


def region_counts(*, hours: int, scope: str = "global", source: str | None = None, confidence: str | None = None, min_frp: float | None = None, daynight: str | None = None, limit: int = 5) -> list[dict[str, Any]]:
    lat = "CASE WHEN latitude < CAST(latitude AS INTEGER) THEN CAST(latitude AS INTEGER)-1 ELSE CAST(latitude AS INTEGER) END"
    lon = "CASE WHEN longitude < CAST(longitude AS INTEGER) THEN CAST(longitude AS INTEGER)-1 ELSE CAST(longitude AS INTEGER) END"
    where, params = _where_clause(hours=hours, scope=scope, source=source, confidence=confidence, min_frp=min_frp, daynight=daynight)
    params.append(limit)
    with connect() as conn:
        rows = conn.execute(f"SELECT {lat} AS latitude_cell, {lon} AS longitude_cell, COUNT(*) AS detections FROM detections{where} GROUP BY latitude_cell, longitude_cell ORDER BY detections DESC, latitude_cell, longitude_cell LIMIT ?", params).fetchall()
    return [dict(row) for row in rows]


def all_window_rows(hours: int, scope: str = "global") -> list[Detection]:
    return query_detections(hours=hours, scope=scope)


def count_records() -> int:
    with connect() as conn:
        return int(conn.execute("SELECT COUNT(*) FROM detections").fetchone()[0])


def summary_stats(hours: int, scope: str = "global", source: str | None = None, confidence: str | None = None, min_frp: float | None = None, daynight: str | None = None) -> dict[str, Any]:
    where, params = _where_clause(hours=hours, scope=scope, source=source, confidence=confidence, min_frp=min_frp, daynight=daynight)
    lat = "CASE WHEN latitude < CAST(latitude AS INTEGER) THEN CAST(latitude AS INTEGER)-1 ELSE CAST(latitude AS INTEGER) END"
    lon = "CASE WHEN longitude < CAST(longitude AS INTEGER) THEN CAST(longitude AS INTEGER)-1 ELSE CAST(longitude AS INTEGER) END"
    with connect() as conn:
        row = conn.execute(f"SELECT COUNT(*) total, SUM(CASE WHEN {NORMALIZED_CONFIDENCE}='high' THEN 1 ELSE 0 END) high_count, AVG(frp) avg_frp, MAX(frp) max_frp, COUNT(DISTINCT CAST(({lat}) AS TEXT) || ':' || CAST(({lon}) AS TEXT)) active_cells FROM detections{where}", params).fetchone()
        latest = conn.execute("SELECT MAX(finished_at) FROM ingestion_runs WHERE status IN ('success','partial') AND sources_succeeded != '[]'").fetchone()[0]
    return {"total_detections": int(row["total"] or 0), "high_confidence_detections": int(row["high_count"] or 0), "average_frp": float(row["avg_frp"] or 0), "maximum_frp": float(row["max_frp"] or 0), "active_grid_cells": int(row["active_cells"] or 0), "last_successful_ingestion": latest}


def latest_run() -> dict[str, Any] | None:
    with connect() as conn:
        row = conn.execute("SELECT * FROM ingestion_runs ORDER BY started_at DESC LIMIT 1").fetchone()
    if not row:
        return None
    item = dict(row)
    for field in ("sources_requested", "sources_succeeded", "source_results"):
        item[field] = json.loads(item.get(field) or "[]")
    # The table's primary key is `id`; expose it as run_id so the UI and
    # notification feed can distinguish successive ingestions.
    item["run_id"] = item.get("id")
    return item


def last_successful_run_at() -> str | None:
    with connect() as conn:
        return conn.execute("SELECT MAX(finished_at) FROM ingestion_runs WHERE status IN ('success','partial') AND sources_succeeded != '[]'").fetchone()[0]
