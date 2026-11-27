from __future__ import annotations

import csv
import json
import os
import shutil
import subprocess
from pathlib import Path

from app.config import BACKEND_ROOT

DATA_ROOT = (BACKEND_ROOT / "data" / "pig").resolve()
MANIFEST = Path(os.getenv("FIREWATCH_PIG_RUN_MANIFEST", str(DATA_ROOT / "run-manifest.json"))).resolve()

def _history() -> list[dict]:
    try:
        obj = json.loads(MANIFEST.read_text(encoding="utf-8"))
        return [x for x in obj.get("runs", []) if isinstance(x, dict)]
    except (OSError, json.JSONDecodeError, AttributeError):
        return []

def latest() -> dict | None:
    runs = _history()
    return next((r for r in reversed(runs) if isinstance(r, dict)), None)

def status() -> dict:
    run = latest()
    installed = bool(shutil.which("pig"))
    hadoop_tools = bool(shutil.which("hdfs")) and bool(shutil.which("yarn"))
    configured = installed and hadoop_tools
    if configured: label="CONFIGURED"
    elif run and run.get("execution_status") == "SUCCEEDED": label="RUNS RECORDED"
    elif not installed: label="PIG NOT CONFIGURED"
    else: label="HADOOP NOT CONFIGURED"
    connectivity = "NOT VERIFIED"
    if hadoop_tools:
        try:
            hdfs_bin=os.environ.get("HDFS_BIN", "hdfs")
            yarn_bin=os.environ.get("YARN_BIN", "yarn")
            subprocess.run([hdfs_bin,"dfs","-test","-d",os.environ.get("FIREWATCH_HDFS_ROOT","/firewatch")],check=True,capture_output=True,timeout=3)
            nodes=subprocess.run([yarn_bin,"node","-list","-all"],check=True,capture_output=True,text=True,timeout=3)
            connectivity="CONNECTED" if "RUNNING" in nodes.stdout.upper() else "NO RUNNING YARN NODES"
        except (OSError, subprocess.SubprocessError):
            connectivity="ERROR"
    elif run and run.get("execution_status") == "SUCCEEDED":
        connectivity="AVAILABLE DURING LAST RUN"
    return {"pig_status": label, "pig_binary_available": installed, "hadoop_tools_available":hadoop_tools, "hadoop_connectivity": connectivity, "latest_run": run}

def results() -> dict:
    runs = _history()
    latest_run = latest()
    successful = next((r for r in reversed(runs) if r.get("execution_status") == "SUCCEEDED"), None)
    return {"status": "NOT RUN" if latest_run is None else latest_run.get("execution_status", "UNKNOWN"), "latest_run": latest_run, "latest_successful_run": successful, "history": list(reversed(runs[-25:]))}

def operation(name: str) -> dict:
    runs = _history()
    run = next((r for r in reversed(runs) if r.get("execution_status") == "SUCCEEDED"), None)
    if run is None:
        latest_run = latest()
        return {"status": "NOT RUN" if latest_run is None else latest_run.get("execution_status", "FAILED"), "rows": [], "record_count": None}
    info = (run.get("outputs") or {}).get(name)
    if not info:
        return {"status": "OUTPUT UNAVAILABLE", "rows": [], "record_count": None}
    raw = Path(str(info.get("local_path", "")))
    raw = (DATA_ROOT / raw).resolve() if not raw.is_absolute() else raw.resolve()
    if not raw.is_relative_to(DATA_ROOT) or not raw.is_dir():
        return {"status": "OUTPUT UNAVAILABLE", "rows": [], "record_count": info.get("record_count")}
    columns = info.get("schema", [])
    rows: list[dict] = []
    for part in sorted(raw.glob("part-*")):
        with part.open(encoding="utf-8", newline="") as f:
            for values in csv.reader(f):
                if values:
                    rows.append(dict(zip(columns, values)))
    return {"status": "SUCCEEDED", "rows": rows, "record_count": info.get("record_count"), "run_id": run.get("run_id")}

def launch() -> None:
    runner = BACKEND_ROOT.parent / "bigdata" / "pig" / "runner" / "run_pig_pipeline.py"
    if os.name == "nt":
        wsl = shutil.which("wsl.exe")
        if not wsl:
            raise RuntimeError("Run the Pig pipeline inside the configured WSL2/Linux Hadoop environment")
        subprocess.run([wsl,"--exec","python3","-c","pass"],check=True,capture_output=True,timeout=8)
        drive = runner.drive.rstrip(":").lower()
        wsl_path = "/mnt/" + drive + runner.as_posix()[2:]
        subprocess.Popen([wsl, "--exec", "python3", wsl_path], cwd=BACKEND_ROOT.parent, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0))
    else:
        subprocess.Popen([os.environ.get("PYTHON", "python3"), str(runner)], cwd=BACKEND_ROOT.parent, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, start_new_session=True)
