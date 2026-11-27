from __future__ import annotations

import asyncio
import hmac
import ipaddress
import logging
from contextlib import asynccontextmanager
from datetime import datetime, timedelta, timezone

from apscheduler.schedulers.asyncio import AsyncIOScheduler
from fastapi import FastAPI, Header, HTTPException, Request
from fastapi.middleware.cors import CORSMiddleware

from app.config import SUPPORTED_SOURCES, get_settings
from app.database.connection import initialize_database
from app.database.repository import summary_stats
from app.routers.analytics import router as analytics_router
from app.routers.bigdata import router as bigdata_router
from app.routers.pig import router as pig_router
from app.routers.pipeline import router as pipeline_router
from app.routers.spark import router as spark_router
from app.routers.detections import router as detections_router
from app.routers.system import router as system_router
from app.services.firms_client import FirmsAPIError
from app.services.ingestion_service import IngestionBusy, IngestionService
from app.services.security import install_redaction_filter, safe_error_detail

# HTTPX can log full request URLs, and the FIRMS Area API embeds the MAP_KEY in
# the path. Keep third-party request logging quiet and redact our own output.
logging.getLogger("httpx").setLevel(logging.WARNING)

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
install_redaction_filter()
logger = logging.getLogger(__name__)
_manual_last_requested: datetime | None = None


async def _scheduled_collection(service: IngestionService) -> None:
    try:
        await service.run_collection()
    except Exception as exc:  # noqa: BLE001 - scheduled work must never crash the loop
        logger.error("Scheduled FIRMS collection did not complete: %s", safe_error_detail(exc))


@asynccontextmanager
async def lifespan(app: FastAPI):
    settings = get_settings()
    logger.info("Initializing FIREWATCH database")
    initialize_database()
    logger.info("FIREWATCH database initialized")
    service = IngestionService(settings)
    app.state.ingestion_service = service
    app.state.scheduler = None
    initial_task: asyncio.Task | None = None
    if settings.firms_map_key:
        scheduler = AsyncIOScheduler(timezone=timezone.utc)
        scheduler.add_job(_scheduled_collection, "interval", minutes=settings.poll_interval_minutes, args=[service], id="firms-collection", max_instances=1, coalesce=True, misfire_grace_time=300)
        scheduler.start()
        app.state.scheduler = scheduler
        initial_task = asyncio.create_task(_scheduled_collection(service), name="firms-initial-collection")
        logger.info("FIRMS collection scheduled every %d minutes for configured sources", settings.poll_interval_minutes)
    else:
        logger.info("FIRMS_MAP_KEY is not configured; scheduled collection is disabled")
    try:
        yield
    finally:
        if app.state.scheduler:
            app.state.scheduler.shutdown(wait=False)
        if initial_task and not initial_task.done():
            initial_task.cancel()
            try:
                await initial_task
            except asyncio.CancelledError:
                pass


app = FastAPI(title="FIREWATCH 360 API", version="1.0.0", lifespan=lifespan)
app.add_middleware(CORSMiddleware, allow_origins=list(get_settings().frontend_origins), allow_credentials=False, allow_methods=["GET", "POST", "OPTIONS"], allow_headers=["Content-Type", "X-Ingestion-Token"])
app.include_router(detections_router)
app.include_router(analytics_router)
app.include_router(bigdata_router)
app.include_router(pig_router)
app.include_router(pipeline_router)
app.include_router(spark_router)
app.include_router(system_router)


@app.get("/api/health")
def health():
    settings = get_settings()
    return {"status": "healthy", "backend": "FIREWATCH 360 API", "nasa_map_key_configured": bool(settings.firms_map_key)}


@app.get("/api/v1/summary")
def summary(hours: int = 24, scope: str = "global", source: str | None = None, confidence: str | None = None, min_frp: float | None = None, daynight: str | None = None):
    """Dashboard summary. Mirrors the analytics filter contract exactly."""
    if hours not in (24, 168, 720) or scope not in ("global", "india"):
        raise HTTPException(status_code=422, detail="hours must be 24, 168, or 720; scope must be global or india")
    if source and source not in SUPPORTED_SOURCES:
        raise HTTPException(status_code=422, detail="Unsupported source")
    if confidence and confidence.strip().lower() not in {"l", "n", "h", "low", "nominal", "high"}:
        raise HTTPException(status_code=422, detail="Confidence must be low, nominal, high (or l, n, h)")
    if min_frp is not None and min_frp < 0:
        raise HTTPException(status_code=422, detail="min_frp must be zero or greater")
    if daynight and daynight.upper() not in ("D", "N"):
        raise HTTPException(status_code=422, detail="daynight must be D or N")
    return summary_stats(hours, scope, source, confidence, min_frp, daynight)


def _is_loopback(request: Request) -> bool:
    host = request.client.host if request.client else ""
    try:
        return ipaddress.ip_address(host).is_loopback
    except ValueError:
        return False


@app.post("/api/v1/ingestion/run")
async def run_ingestion(request: Request, x_ingestion_token: str | None = Header(default=None)):
    settings = get_settings()
    if settings.ingestion_trigger_token:
        if not x_ingestion_token or not hmac.compare_digest(x_ingestion_token, settings.ingestion_trigger_token):
            raise HTTPException(status_code=401, detail="A valid X-Ingestion-Token is required")
    elif not _is_loopback(request):
        raise HTTPException(status_code=403, detail="Manual ingestion is available only from localhost unless a trigger token is configured")
    if not settings.firms_map_key:
        raise HTTPException(status_code=503, detail="NASA FIRMS is not configured")
    global _manual_last_requested
    now = datetime.now(timezone.utc)
    if _manual_last_requested and now - _manual_last_requested < timedelta(minutes=settings.manual_cooldown_minutes):
        seconds = int((timedelta(minutes=settings.manual_cooldown_minutes) - (now - _manual_last_requested)).total_seconds())
        raise HTTPException(status_code=429, detail="Manual ingestion cooldown is active", headers={"Retry-After": str(max(seconds, 1))})
    _manual_last_requested = now
    try:
        return await request.app.state.ingestion_service.run_collection()
    except IngestionBusy as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc
    except FirmsAPIError as exc:
        raise HTTPException(status_code=502, detail=str(exc)) from exc
