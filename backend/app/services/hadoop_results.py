from __future__ import annotations

import csv
import json
import os
import shutil
from pathlib import Path

from app.config import BACKEND_ROOT

DATA_ROOT = (BACKEND_ROOT / "data" / "hadoop").resolve()
MANIFEST = Path(os.getenv("FIREWATCH_HADOOP_RUN_MANIFEST", str(DATA_ROOT / "run-manifest.json"))).resolve()

def _manifest() -> dict:
    if not MANIFEST.is_file():
        return {"runs": []}
    try:
        value = json.loads(MANIFEST.read_text(encoding="utf-8"))
        return value if isinstance(value, dict) and isinstance(value.get("runs", []), list) else {"runs": []}
    except (OSError, json.JSONDecodeError):
        return {"runs": []}

def _latest() -> dict | None:
    runs = _manifest().get("runs", [])
    return next((r for r in reversed(runs) if isinstance(r, dict)), None)

def status() -> dict:
    run = _latest()
    hadoop_configured = bool(os.getenv("FIREWATCH_HDFS_URI")) and bool(shutil.which("hdfs")) and bool(shutil.which("yarn"))
    if hadoop_configured:
        hdfs_status = "CONFIGURED"
    elif run and run.get("status") == "SUCCEEDED":
        hdfs_status = "RUNS RECORDED"
    else:
        hdfs_status = "HADOOP NOT CONFIGURED"
    return {"hdfs_status": hdfs_status, "hdfs_uri_configured": bool(os.getenv("FIREWATCH_HDFS_URI")), "hadoop_binary_available": bool(shutil.which("hadoop")), "yarn_binary_available": bool(shutil.which("yarn")), "latest_run": run, "jobs": (run or {}).get("jobs", {})}

def results() -> dict:
    run = _latest()
    return {"status": "NOT RUN" if not run else run.get("status", "UNKNOWN"), "latest_run": run, "jobs": (run or {}).get("jobs", {})}

def job_rows(name: str) -> dict:
    run = _latest()
    job = ((run or {}).get("jobs") or {}).get(name)
    if not job or job.get("status") != "SUCCEEDED":
        return {"status": "NOT RUN" if not run or not job else job.get("status", "UNKNOWN"), "rows": [], "job": job}
    raw = Path(str(job.get("local_output", "")))
    raw = (DATA_ROOT / raw).resolve() if not raw.is_absolute() else raw.resolve()
    if not raw.is_relative_to(DATA_ROOT) or not raw.is_dir():
        return {"status": "OUTPUT UNAVAILABLE", "rows": [], "job": job}
    rows: list[dict] = []
    for file in sorted(raw.glob("part-*")):
        with file.open(encoding="utf-8", newline="") as f:
            rows.extend(csv.DictReader(f))
    return {"status": "SUCCEEDED", "rows": rows, "job": job}
