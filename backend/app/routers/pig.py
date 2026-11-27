import hmac
import ipaddress
import subprocess

from fastapi import APIRouter, Header, HTTPException, Request

from app.config import get_settings
from app.services import pig_results

router = APIRouter(prefix="/api/v1/bigdata/pig", tags=["big-data"])

@router.get("/status")
def pig_status(): return pig_results.status()

@router.get("/results")
def pig_run_results(): return pig_results.results()

@router.get("/confidence")
def confidence_results():
    return {"by_satellite": pig_results.operation("confidence_by_satellite"), "by_date": pig_results.operation("confidence_by_date")}

@router.get("/frp-distribution")
def frp_results():
    return {"by_band": pig_results.operation("frp_by_band"), "by_satellite": pig_results.operation("frp_by_satellite"), "by_date": pig_results.operation("frp_by_date")}

@router.get("/day-night")
def day_night_results():
    return {"by_grid": pig_results.operation("day_night_by_grid"), "by_satellite": pig_results.operation("day_night_by_satellite")}

@router.get("/hotspots")
def hotspot_results(): return pig_results.operation("hotspots_top20")

@router.post("/run", status_code=202)
def trigger_pipeline(request: Request, x_ingestion_token: str | None = Header(default=None)):
    settings = get_settings()
    if settings.ingestion_trigger_token:
        if not x_ingestion_token or not hmac.compare_digest(x_ingestion_token, settings.ingestion_trigger_token):
            raise HTTPException(status_code=401, detail="A valid X-Ingestion-Token is required")
    else:
        host = request.client.host if request.client else ""
        try:
            if not ipaddress.ip_address(host).is_loopback:
                raise HTTPException(status_code=403, detail="Manual Pig execution is available only from localhost unless a trigger token is configured")
        except ValueError:
            raise HTTPException(status_code=403, detail="Manual Pig execution is available only from localhost unless a trigger token is configured")
    try:
        pig_results.launch()
    except (OSError, RuntimeError, subprocess.SubprocessError) as exc:
        raise HTTPException(status_code=503, detail=f"Could not start the Pig runner: {exc}")
    return {"status": "QUEUED", "message": "Pig execution was queued in the configured WSL2/Linux environment. Refresh status for the run manifest."}
