from __future__ import annotations

import sqlite3
from contextlib import contextmanager
from collections.abc import Iterator

from app.config import get_settings


def initialize_database() -> None:
    settings = get_settings()
    settings.database_path.parent.mkdir(parents=True, exist_ok=True)
    with connect() as conn:
        conn.execute("PRAGMA journal_mode=WAL")
        conn.executescript("""
        CREATE TABLE IF NOT EXISTS detections (
            id TEXT PRIMARY KEY,
            latitude REAL NOT NULL,
            longitude REAL NOT NULL,
            brightness REAL,
            scan REAL,
            track REAL,
            acq_date TEXT NOT NULL,
            acq_time TEXT NOT NULL,
            acquired_at TEXT NOT NULL,
            satellite TEXT NOT NULL,
            instrument TEXT NOT NULL,
            confidence TEXT NOT NULL,
            version TEXT NOT NULL,
            bright_ti5 REAL,
            frp REAL NOT NULL,
            daynight TEXT NOT NULL,
            source TEXT NOT NULL,
            ingested_at TEXT NOT NULL
        );
        CREATE INDEX IF NOT EXISTS idx_detections_acquired ON detections(acquired_at);
        CREATE INDEX IF NOT EXISTS idx_detections_source ON detections(source);
        CREATE INDEX IF NOT EXISTS idx_detections_confidence ON detections(confidence);
        CREATE TABLE IF NOT EXISTS ingestion_runs (
            id TEXT PRIMARY KEY,
            started_at TEXT NOT NULL,
            finished_at TEXT,
            status TEXT NOT NULL,
            sources_requested TEXT NOT NULL,
            sources_succeeded TEXT NOT NULL DEFAULT '',
            inserted_count INTEGER NOT NULL DEFAULT 0,
            existing_count INTEGER NOT NULL DEFAULT 0,
            source_results TEXT NOT NULL DEFAULT '[]',
            error TEXT
        );
        """)
        # Forward-compatible migration for databases created before per-source
        # outcome reporting existed. Existing historical rows are preserved.
        columns = {row[1] for row in conn.execute("PRAGMA table_info(ingestion_runs)")}
        if "source_results" not in columns:
            conn.execute("ALTER TABLE ingestion_runs ADD COLUMN source_results TEXT NOT NULL DEFAULT '[]'")


@contextmanager
def connect() -> Iterator[sqlite3.Connection]:
    settings = get_settings()
    settings.database_path.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(settings.database_path, timeout=30)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA foreign_keys=ON")
    try:
        yield conn
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()
