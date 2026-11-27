# FIREWATCH 360 API

The FastAPI service collects and stores NASA FIRMS VIIRS NRT CSV observations. See the root [README](../README.md) for full setup and frontend instructions.

## Quick start

From this directory:

```bash
python -m venv .venv
source .venv/Scripts/activate
pip install -r requirements.txt
cp .env.example .env
# Add a NASA FIRMS MAP_KEY to .env, then:
uvicorn app.main:app --reload --host 127.0.0.1 --port 8901
```

Without `FIRMS_MAP_KEY`, API health and analytics endpoints remain available, but automated collection is disabled. The frontend then labels its isolated sample records as demo data.

## Endpoints

- `GET /api/health`
- `GET /api/v1/detections?scope=global&hours=24&source=VIIRS_NOAA20_NRT&confidence=high&min_frp=20&limit=5000`
- `GET /api/v1/summary?scope=global&hours=24`
- `GET /api/v1/analytics/hourly`
- `GET /api/v1/analytics/daily`
- `GET /api/v1/analytics/satellites`
- `GET /api/v1/analytics/frp`
- `GET /api/v1/analytics/day-night`
- `GET /api/v1/analytics/regions`
- `GET /api/v1/system/status`
- `POST /api/v1/ingestion/run` (loopback-only unless a trigger token is configured)

Analytics accept the same `scope`, `hours`, `source`, `confidence`, and `daynight` filters. The 30-day UI range uses `hours=720`; NRT sources only remain available for their recent NASA distribution window, so longer ranges contain records collected and retained while this service was running.

Run mocked tests with `python -m pytest -q`. Live API calls are not made by automated tests.
