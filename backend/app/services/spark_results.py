from __future__ import annotations
import json
import os
import shutil
import subprocess
from pathlib import Path
from app.config import BACKEND_ROOT

DATA_ROOT=(BACKEND_ROOT/"data"/"spark").resolve()
MANIFEST=Path(os.environ.get("FIREWATCH_SPARK_MANIFEST",str(DATA_ROOT/"run-manifest.json"))).resolve()

def _runs()->list[dict]:
    try:
        value=json.loads(MANIFEST.read_text(encoding="utf-8"))
        return [r for r in value.get("runs",[]) if isinstance(r,dict)]
    except (OSError,json.JSONDecodeError,AttributeError): return []

def latest_run()->dict|None:
    runs=_runs()
    return runs[-1] if runs else None

def latest_successful()->dict|None:
    return next((r for r in reversed(_runs()) if r.get("execution_status")=="SUCCEEDED"),None)

def status()->dict:
    run=latest_run(); installed=bool(shutil.which("spark-submit"))
    if installed: label="CONFIGURED"
    elif run and run.get("execution_status")=="SUCCEEDED": label="RUNS RECORDED"
    else: label="SPARK NOT CONFIGURED"
    return {"spark_status":label,"spark_submit_available":installed,"latest_run":run,"latest_successful_run_id":(latest_successful() or {}).get("run_id")}

def results()->dict:
    run=latest_run(); success=latest_successful()
    if run is None: state="SPARK NOT RUN"
    elif run.get("execution_status")!="SUCCEEDED": state="SPARK EXECUTION FAILED"
    else: state="SUCCEEDED"
    return {"status":state,"latest_run":run,"latest_successful_run":success,"history":list(reversed(_runs()[-25:]))}

def summary(job:str,name:str)->dict:
    run=latest_successful()
    if not run: return {"status":"SPARK NOT RUN" if latest_run() is None else "SPARK EXECUTION FAILED","rows":[]}
    relative=run.get("api_local_path")
    if not relative: return {"status":"OUTPUT UNAVAILABLE","rows":[]}
    root=Path(str(relative)); root=(DATA_ROOT/root).resolve() if not root.is_absolute() else root.resolve()
    folder=(root/job/name).resolve()
    if not folder.is_relative_to(DATA_ROOT) or not folder.is_dir(): return {"status":"OUTPUT UNAVAILABLE","rows":[]}
    rows=[]
    for file in sorted(folder.glob("part-*.json")):
        with file.open(encoding="utf-8") as stream:
            for line in stream:
                if line.strip(): rows.append(json.loads(line))
    return {"status":"SUCCEEDED","run_id":run.get("run_id"),"rows":rows}

def temporal()->dict:
    return {key:summary("temporal",key) for key in ("hourly","daily","day_night","satellite_daily")}

def hotspots()->dict: return summary("hotspots","top20")
def anomalies()->dict: return summary("anomalies","latest")
def satellites()->dict: return {key:summary("satellites",key) for key in ("by_source","by_grid","daily")}
def classification()->dict: return {key:summary("classification",key) for key in ("distribution","cells")}

def launch()->None:
    script=BACKEND_ROOT.parent/"bigdata"/"spark"/"runner"/"spark_runner.py"
    if os.name=="nt":
        wsl=shutil.which("wsl.exe")
        if not wsl: raise RuntimeError("Run Spark in the configured WSL2/Linux Hadoop environment")
        subprocess.run([wsl,"--exec","python3","-c","pass"],check=True,capture_output=True,timeout=8)
        drive=script.drive.rstrip(":").lower(); wsl_script="/mnt/"+drive+script.as_posix()[2:]
        subprocess.Popen([wsl,"--exec","python3",wsl_script],cwd=BACKEND_ROOT.parent,stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL,creationflags=getattr(subprocess,"CREATE_NO_WINDOW",0))
    else:
        subprocess.Popen([os.environ.get("PYTHON","python3"),str(script)],cwd=BACKEND_ROOT.parent,stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL,start_new_session=True)
