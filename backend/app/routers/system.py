from datetime import timezone

from fastapi import APIRouter, Request

from app.config import get_settings
from app.database.repository import count_records, last_successful_run_at, latest_run

router = APIRouter(prefix="/api/v1/system", tags=["system"])


@router.get("/status")
def status(request: Request):
    settings = get_settings()
    run = latest_run()
    last_success = last_successful_run_at()
    if not settings.firms_map_key:
        api_status = "not_configured"
    elif last_success:
        api_status = "connected"
    elif run and run["status"] == "failed":
        api_status = "error"
    else:
        api_status = "configured"
    scheduler = getattr(request.app.state, "scheduler", None)
    job = scheduler.get_job("firms-collection") if scheduler else None
    return {
        "backend_status": "healthy",
        "nasa_api_connection_status": api_status,
        "nasa_map_key_configured": bool(settings.firms_map_key),
        "last_collection_time": last_success,
        "next_scheduled_collection": job.next_run_time.astimezone(timezone.utc).isoformat() if job and job.next_run_time else None,
        "total_records_stored": count_records(),
        "latest_collection_result": run,
        "configured_sources": list(settings.firms_sources),
        "poll_interval_minutes": settings.poll_interval_minutes,
    }
