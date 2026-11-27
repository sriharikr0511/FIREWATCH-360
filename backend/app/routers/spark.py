import hmac
import ipaddress
import subprocess
from fastapi import APIRouter, Header, HTTPException, Request
from app.config import get_settings
from app.services import spark_results

router=APIRouter(prefix="/api/v1/bigdata/spark",tags=["big-data"])

@router.get("/status")
def spark_status(): return spark_results.status()

@router.get("/results")
def spark_run_results(): return spark_results.results()

@router.get("/temporal")
def temporal_results(): return spark_results.temporal()

@router.get("/hotspots")
def hotspot_results(): return spark_results.hotspots()

@router.get("/anomalies")
def anomaly_results(): return spark_results.anomalies()

@router.get("/satellites")
def satellite_results(): return spark_results.satellites()

@router.get("/classification")
def classification_results(): return spark_results.classification()

@router.get("/history")
def execution_history(): return spark_results.results()["history"]

@router.post("/run",status_code=202)
def trigger_spark(request:Request,x_ingestion_token:str|None=Header(default=None)):
    settings=get_settings()
    if settings.ingestion_trigger_token:
        if not x_ingestion_token or not hmac.compare_digest(x_ingestion_token,settings.ingestion_trigger_token):
            raise HTTPException(status_code=401,detail="A valid X-Ingestion-Token is required")
    else:
        host=request.client.host if request.client else ""
        try:
            if not ipaddress.ip_address(host).is_loopback: raise HTTPException(status_code=403,detail="Manual Spark execution is available only from localhost unless a trigger token is configured")
        except ValueError: raise HTTPException(status_code=403,detail="Manual Spark execution is available only from localhost unless a trigger token is configured")
    try: spark_results.launch()
    except (OSError,RuntimeError,subprocess.SubprocessError) as exc: raise HTTPException(status_code=503,detail=f"Could not start the Spark runner: {exc}")
    return {"status":"QUEUED","message":"Spark execution was queued in the configured WSL2/Linux environment. Refresh status to read its manifest."}
