# FIREWATCH 360

FIREWATCH 360 is a satellite fire intelligence project with a React dashboard and a FastAPI ingestion backend. NASA FIRMS credentials stay in the backend process; they are never sent to or bundled into the browser.

## Requirements

- Node.js 20.19+ or 22.12+
- Python 3.11+
- npm and pip
- A NASA FIRMS MAP_KEY for live ingestion. Without one, the backend still runs and the frontend clearly uses isolated demonstration data.

## Quick start (Windows)

After the one-time install in [docs/PROJECT_SETUP.md](docs/PROJECT_SETUP.md):

```powershell
.\scripts\start-firewatch.ps1
```

This validates the environment, starts FastAPI from `backend/`, waits for `/api/health`, then starts Vite. It never kills an unknown process and reports the owning PID if a port is busy. Use `start-backend.ps1 -Port 8902` plus `start-frontend.ps1 -BackendPort 8902` to change the backend port consistently.

Open the dashboard at <http://localhost:8899/>, Swagger at <http://127.0.0.1:8901/docs>, and health at <http://127.0.0.1:8901/api/health>.

The full setup, port/WinError 10013 diagnosis, API contract, demo/live behaviour and current Hadoop/Pig/Spark verification state are documented in [docs/PROJECT_SETUP.md](docs/PROJECT_SETUP.md). Phase 7 results are in [docs/PHASE7_TESTING_REPORT.md](docs/PHASE7_TESTING_REPORT.md).

## Run the backend

Open a terminal in the project folder and run:

```bash
cd backend
python -m venv .venv
```

Activate the environment:

```bash
# Git Bash
source .venv/Scripts/activate

# PowerShell alternative
# .venv\Scripts\Activate.ps1
```

Install dependencies and configure the backend:

```bash
pip install -r requirements.txt
cp .env.example .env   # only if backend/.env does not already exist
```

Edit `backend/.env` and set `FIRMS_MAP_KEY` to the key issued by [NASA FIRMS](https://firms.modaps.eosdis.nasa.gov/api/map_key/). Keep the value in this backend-only file; do not add it to any `VITE_*` variable. To start the API with a port check and the correct working directory, run from the project root:

```powershell
.\scripts\start-backend.ps1
```

If you start it manually, first change into `backend/` and use the backend virtual environment:

```powershell
cd backend
.\.venv\Scripts\Activate.ps1
python -m uvicorn app.main:app --reload --host 127.0.0.1 --port 8901
```

Do not run `uvicorn app.main:app` from the project root: `app` is inside `backend/`. If Windows reports WinError 10013, use the launcher diagnostics; it checks whether 8901 is occupied or excluded without killing another process or changing the port silently.

FastAPI listens at **http://localhost:8901**. With a MAP_KEY configured, the service performs an initial collection in the background and schedules the three VIIRS NRT sources at the configured interval. Without a key, scheduled ingestion is disabled and the system status reports `not_configured`.

## Run the frontend

Open a second terminal in the project folder:

```bash
cp .env.example .env.local
npm install
npm run dev
```

Open **http://localhost:8899**. The frontend and API ports are configured as `8899` and `8901`. The frontend API base URL is set in `.env.example` as `http://127.0.0.1:8901/api/v1`.

## Verify the integration

Check backend health and status:

```bash
curl http://localhost:8901/api/health
curl http://127.0.0.1:8901/api/v1/system/status
```

For a manual live collection test, use the backend’s localhost-only endpoint (or set `INGESTION_TRIGGER_TOKEN` and pass it as `X-Ingestion-Token`):

```bash
curl -X POST http://127.0.0.1:8901/api/v1/ingestion/run
curl "http://127.0.0.1:8901/api/v1/detections?scope=global&hours=24&limit=100"
```

The dashboard displays **LIVE NASA DATA · NASA FIRMS · VIIRS** only after the backend records a successful NASA collection. If the key is missing, the backend is unavailable, or there are no successful live records yet, the UI will show a distinct demo, waiting, or error state. No demo observations are mixed into live responses.

## Configuration

Backend variables and defaults are documented in [backend/.env.example](backend/.env.example). Important settings:

- `FIRMS_MAP_KEY` — server-only NASA API key
- `FIRMS_SOURCES` — enabled VIIRS NRT sources
- `FIRMS_AREA` and `FIRMS_DAY_RANGE` — Area API query; day range must be 1–5
- `FIRMS_POLL_INTERVAL_MINUTES` — scheduled poll interval, default 60
- `DATABASE_URL` — SQLite location
- `FIREWATCH_DATA_DIR` — raw snapshot and partitioned landing-data root
- `INGESTION_TRIGGER_TOKEN` — optional token for remote manual ingestion; without it, manual ingestion is restricted to loopback clients

The React client reads `VITE_API_BASE_URL`; it must contain the FastAPI base path and must never contain NASA credentials.

## Workspace features

- **Notification centre** derives alerts from real ingestion runs, per-source outcomes, stale data and pipeline manifests; read/dismiss state persists in the browser.
- **Environment menu** switches between Auto, Live NASA and an isolated Demo dataset, and persists the choice.
- **Big Data Processing** has dedicated Pipeline, Hadoop MapReduce, Apache Pig, Apache Spark, Data Lineage and Execution History pages. Only manifest-backed runs appear; unrun stages say `NOT RUN` or `SKIPPED`.
- **FireWatch Analyst** builds a cited brief from the loaded observations and exports JSON/CSV; unavailable batch analytics remain labelled.
- **Help centre and Preferences** are functional: searchable operator guidance, plus density, refresh interval, default scope/range, banners and reduced motion that apply immediately.

## Tests and builds

Run backend tests from `backend/`:

```bash
python -m pytest -q
```

The suite mocks NASA responses; it does not require or expose a live MAP_KEY. Run the frontend production build from the project root:

```bash
npm run build
```

## Data and processing notes

- SQLite serves normalized observations and ingestion status.
- Raw CSV snapshots are kept under `backend/data/raw/firms/source=.../` with unique timestamped names.
- Newly inserted records are exported by acquisition date under `backend/data/landing/firms/acq_date=YYYY-MM-DD/` as normalized CSV for batch processing.
- API analytics use UTC timestamps and 1-degree latitude/longitude cells; cell labels are coordinates, not inferred country names.
- NASA VIIRS confidence remains categorical (`low`, `nominal`, `high`), and FRP is in megawatts.
- Java Hadoop MapReduce jobs aggregate normalized landing data into grid, satellite, and hourly statistics. They require a separately configured HDFS/YARN cluster; this project does not install Hadoop or start cluster services automatically. The Big Data screen displays results only after a real YARN run.
- Apache Pig scripts and a YARN-only pipeline runner now clean and analyze normalized HDFS observations. See [the WSL2 Hadoop guide](docs/HADOOP_SETUP.md) and [Pig setup](bigdata/pig/docs/PIG_SETUP.md); Pig code, runner, tests, and schemas are under `bigdata/pig/`.
- PySpark batch analytics consume a successful Pig clean-output run and write execution-specific Parquet plus compact API summaries. The runner uses YARN by default and refuses implicit local fallback. See [Spark setup](bigdata/spark/docs/SPARK_SETUP.md) and [Spark analytics](bigdata/spark/docs/SPARK_ANALYTICS.md). Spark 4.3.0 is pinned for Hadoop 3.5+; use the documented WSL/Linux environment. This desktop session could not access WSL or verify a real Pig/HDFS/YARN run, so no distributed Spark results are claimed here.
- The unified pipeline APIs coordinate NASA ingestion → HDFS → independent MapReduce/Pig branches → Spark from successful Pig output, persist stage-level lineage and serve consolidated analytical reports. Start and monitor it from Big Data Processing or use [pipeline execution](docs/PIPELINE_EXECUTION.md). Architecture, lineage, testing and setup are described in [docs/COMPLETE_ARCHITECTURE.md](docs/COMPLETE_ARCHITECTURE.md), [docs/DATA_LINEAGE.md](docs/DATA_LINEAGE.md), [docs/TESTING_GUIDE.md](docs/TESTING_GUIDE.md) and [docs/PROJECT_SETUP.md](docs/PROJECT_SETUP.md).

## Run the Spark analytics phase

Run from the project root inside the configured WSL/Linux environment after Hadoop, HDFS, YARN, Pig and a successful Pig manifest/output are available:

```bash
source .venv-spark/bin/activate
python3 bigdata/spark/runner/spark_runner.py
```

For an explicitly local development run against configured HDFS, pass `--master 'local[*]' --allow-local`; the manifest and dashboard label it **LOCAL DEVELOPMENT EXECUTION**. The regular run uses YARN and records the actual application ID and output paths. Start the FastAPI and frontend using the steps above to view stored results in Big Data Processing. A manual backend trigger is available at `POST /api/v1/bigdata/spark/run` and follows the ingestion endpoint's loopback/token security rules.
