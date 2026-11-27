# FIREWATCH 360 — project setup and operations guide

FIREWATCH 360 is a satellite fire-intelligence workspace: a React/Vite dashboard, a FastAPI ingestion and analytics service backed by SQLite, and Hadoop MapReduce, Apache Pig and PySpark batch stages driven from recorded manifests.

This guide is the supported way to run it on Windows. It also records what is verified on this machine and what still requires the separate WSL2/Linux Hadoop environment.

---

## 1. Requirements

| Component | Requirement |
|---|---|
| Node.js | 20.19+ or 22.12+ |
| npm | included with Node.js |
| Python | 3.11+ (this checkout uses 3.12.4) |
| Browser | current Chrome/Edge/Firefox |
| NASA key | FIRMS `MAP_KEY` for live ingestion (optional for demo) |
| Big Data | WSL2/Linux with Java, Hadoop HDFS/YARN, Pig and Spark for distributed execution |

The frontend runs on **8899**. The backend runs on **8901** by default.

---

## 2. First-time setup

### 2.1 Backend

From the project root in PowerShell:

```powershell
cd backend
python -m venv .venv
.\.venv\Scripts\python.exe -m pip install -r requirements.txt
Copy-Item .env.example .env   # only if .env does not already exist
```

Git Bash:

```bash
cd backend
python -m venv .venv
./.venv/Scripts/python.exe -m pip install -r requirements.txt
cp .env.example .env   # only if .env does not already exist
```

Edit `backend/.env` and set the server-only NASA key:

```ini
FIRMS_MAP_KEY=your-rotated-nasa-firms-key
```

Never put this value in `.env.local`, any `VITE_*` variable, source code, screenshots or chat. If a key has ever appeared in a terminal transcript, rotate it at <https://firms.modaps.eosdis.nasa.gov/api/map_key/> and update `backend/.env`.

**Do not overwrite an existing `backend/.env` with the template.** Existing credentials and data directories must be preserved.

### 2.2 Frontend

From the project root:

```powershell
npm install
```

`.env.local` already contains:

```ini
VITE_API_BASE_URL=http://127.0.0.1:8901/api/v1
```

Only change it if you deliberately change the backend port; the startup scripts export a matching value for their child process.

---

## 3. Start the application

### 3.1 One command (recommended)

```powershell
.\scripts\start-firewatch.ps1
```

This opens two PowerShell windows:

1. backend launcher, which validates `backend/app/main.py`, the virtual environment and the port, then starts uvicorn from `backend/`;
2. frontend launcher, which starts Vite after the backend reports healthy.

The script checks an existing healthy backend first. It **never terminates a process it did not start**.

### 3.2 Separate services

Backend:

```powershell
.\scripts\start-backend.ps1
# or a different port:
.\scripts\start-backend.ps1 -Port 8902
```

Frontend (use the same backend port):

```powershell
.\scripts\start-frontend.ps1 -BackendPort 8901
```

Git Bash equivalents:

```bash
./scripts/start-backend.sh 8901
./scripts/start-frontend.sh 8901 8899
```

Manual commands, if you prefer them:

```powershell
# PowerShell, from backend/
.\.venv\Scripts\Activate.ps1
python -m uvicorn app.main:app --host 127.0.0.1 --port 8901 --reload
```

```bash
# Git Bash, from backend/
source .venv/Scripts/activate
python -m uvicorn app.main:app --host 127.0.0.1 --port 8901 --reload
```

```powershell
# project root, second terminal
npm run dev
```

### 3.3 Why the working directory matters

`app` is a Python package inside `backend/`. Uvicorn resolves `app.main:app` relative to the **current working directory**. Running the command from the project root cannot import the package:

```text
ModuleNotFoundError: No module named 'app'
```

Run it from `backend/`, or use the supplied scripts, which always change directory first.

---

## 4. Ports and WinError 10013

### 4.1 Configurable backend port

The backend port is a launch parameter, not an application setting:

```powershell
.\scripts\start-backend.ps1 -Port 8902
.\scripts\start-frontend.ps1 -BackendPort 8902
```

The scripts export `VITE_API_BASE_URL=http://127.0.0.1:<port>/api/v1` for the frontend process, so the API base stays synchronised without rewriting your `.env.local`. They also warn if `.env.local` points somewhere else.

If the frontend is served from a non-default origin, add it to `FIREWATCH_FRONTEND_ORIGINS` in `backend/.env` (comma-separated, default `http://localhost:8899,http://127.0.0.1:8899`).

### 4.2 Occupied port

The scripts report the owning PID and stop. They do not kill it:

```powershell
Get-Process -Id <pid> | Select-Object Id, ProcessName, Path
Stop-Process -Id <pid>    # only after you confirm it is safe
```

Inspect all listeners:

```powershell
Get-NetTCPConnection -LocalPort 8901 -State Listen |
  Select-Object LocalAddress, LocalPort, OwningProcess
netstat -ano | findstr :8901
```

### 4.3 WinError 10013

`An attempt was made to access a socket in a way forbidden by its access permissions` is not the same as a normal occupied port. Common causes are Windows excluded port ranges (Hyper-V/WSL/Docker), a permission restriction, or another listener.

```powershell
netsh interface ipv4 show excludedportrange protocol=tcp
```

If the port is inside an excluded range, choose another one and use it consistently:

```powershell
.\scripts\start-backend.ps1 -Port 8902
.\scripts\start-frontend.ps1 -BackendPort 8902
```

Do not let the UI keep pointing at 8901 while the API listens on 8902.

---

## 5. Verify the services

| Surface | URL |
|---|---|
| Dashboard | <http://localhost:8899/> |
| FastAPI Swagger | <http://127.0.0.1:8901/docs> |
| Health | <http://127.0.0.1:8901/api/health> |
| System status | <http://127.0.0.1:8901/api/v1/system/status> |

Expected health response:

```json
{"status":"healthy","backend":"FIREWATCH 360 API","nasa_map_key_configured":true}
```

---

## 6. Live versus demo data

The workspace has an **environment menu** in the top bar with three choices:

- **Auto (backend)** — follows the backend. Falls back to demo only when no MAP_KEY is configured.
- **Live NASA feed** — uses stored NASA FIRMS observations. Shows `WAITING` or `ERROR` instead of silently substituting demo rows.
- **Demo dataset** — isolated sample observations, always labelled `DEMO`, used for UI review and teaching.

Live rows are stored by the backend. The browser never calls NASA. A configured key with no successful collection yet shows `WAITING`, not `LIVE`.

### Ingestion outcomes

Each source is collected independently and receives one of:

- `SUCCESS_WITH_RECORDS` — usable rows returned;
- `SUCCESS_EMPTY` — NASA answered successfully with no rows for the window (not an error);
- `FAILED` — exception class and a redacted message recorded in `ingestion_runs.source_results` and shown in the notification centre.

---

## 7. Big Data Processing pages

The sidebar page now has six sub-sections:

1. **Pipeline** — run, retry, monitor stages, and read manifests.
2. **Hadoop MapReduce** — grid, satellite and hourly statistics from the latest Hadoop manifest.
3. **Apache Pig** — cleaning, confidence, FRP, day/night and hotspot outputs.
4. **Apache Spark** — temporal, hotspot, anomaly, satellite and classification outputs.
5. **Data Lineage** — per-stage inputs, outputs, records, versions and manifest paths.
6. **Execution History** — pipeline, Hadoop, Pig and Spark runs with filters and CSV export.

Every page is manifest-backed. `NOT RUN`, `SKIPPED`, `REUSED`, `OUTPUT UNAVAILABLE` and `FAILED` are real states. No execution metrics are fabricated.

### Current state on this machine

- The recorded pipeline run `20261116T134621Z-8eaf2db1` reached NASA ingestion `SUCCEEDED` and then failed at HDFS upload with:
  `WSL (11 - Relay) ERROR: CreateProcessCommon:881: execvpe(bash) failed: No such file or directory`.
- `wsl.exe` exists but this installation has no usable bash/distribution. Hadoop, Pig and Spark therefore have **no recorded executions here** and remain unverified.
- To complete the distributed phase, install/repair a WSL2 distribution, then configure Java, HDFS, YARN, Pig and Spark as described in [HADOOP_SETUP.md](HADOOP_SETUP.md), [Pig setup](../bigdata/pig/docs/PIG_SETUP.md) and [Spark setup](../bigdata/spark/docs/SPARK_SETUP.md). Retry failed stages from the Pipeline tab.

---

## 8. API contract

Shared filters:

| Parameter | Values |
|---|---|
| `scope` | `global`, `india` |
| `hours` | `24`, `168`, `720` |
| `source` | `VIIRS_SNPP_NRT`, `VIIRS_NOAA20_NRT`, `VIIRS_NOAA21_NRT` |
| `confidence` | `low`, `nominal`, `high`, or legacy aliases `l`, `n`, `h` |
| `min_frp` | number ≥ 0 |
| `daynight` | `D`, `N` |
| `limit` | 1–50000 for detections; 1–5 for regions |

Endpoints used by the dashboard:

```text
GET /api/v1/system/status
GET /api/v1/summary
GET /api/v1/detections
GET /api/v1/analytics/summary
GET /api/v1/analytics/hourly
GET /api/v1/analytics/daily
GET /api/v1/analytics/frp
GET /api/v1/analytics/confidence
GET /api/v1/analytics/day-night
GET /api/v1/analytics/satellites
GET /api/v1/analytics/regions
```

**Confidence distribution semantics:** `/analytics/confidence` returns the overall mix for the active scope, date range, source, minimum FRP and illumination. It intentionally ignores the `confidence` filter so the chart does not collapse to one bar; the detection list still honours that filter. All three categories are always returned, including zero counts.

Invalid values return HTTP 422 with a specific detail string. Tests in `backend/tests/test_api.py` cover every dashboard endpoint with valid and invalid parameters.

Manual ingestion and pipeline execution are loopback-only unless `INGESTION_TRIGGER_TOKEN` is configured, in which case send `X-Ingestion-Token`. Tokens are never stored in the frontend bundle.

---

## 9. Tests and builds

```powershell
cd backend
.\.venv\Scripts\python.exe -m pytest -q
```

```powershell
# project root
npm run build
```

Optional Big Data source tests (they do not prove distributed execution):

```bash
python -m pytest bigdata/spark/tests -q
python -m pytest bigdata/pig/tests -q
```

See [TESTING_GUIDE.md](TESTING_GUIDE.md) and the current [Phase 7 report](PHASE7_TESTING_REPORT.md).

---

## 10. Workspace features

| Feature | Behaviour |
|---|---|
| Notification centre | Real alerts from system status, per-source ingestion results, staleness and pipeline manifests. Read/dismiss state is stored in the browser. Selecting an alert opens the relevant page. |
| Demo environment menu | Auto / Live / Demo, persisted per browser. |
| Help centre | 12 searchable operator topics, including port and WSL troubleshooting, API contract and credential hygiene. Copyable diagnostics contain no secrets. |
| Preferences | Density, refresh interval, default scope/range, banner visibility and reduced motion. Saving applies immediately and persists. |
| FireWatch Analyst | Builds a cited brief from the loaded observation set; exports JSON/CSV; shows verified batch intelligence or explicit unavailability. |
| Responsive UI | Sidebar, tabs, modals and tables adapt down to 360px. |

---

## 11. Troubleshooting

| Symptom | Action |
|---|---|
| `ModuleNotFoundError: app` | Run uvicorn from `backend/` or use the scripts. |
| `WinError 10013` | Check excluded port ranges; choose another port and pass the same port to the frontend. |
| Port already in use | Inspect the PID shown by the script; stop it manually only after verification. |
| Dashboard shows DEMO while a key exists | Check the environment menu is not set to Demo, then check `/api/v1/system/status`. |
| `WAITING` | The key is configured but no successful collection has completed yet. Wait for the scheduler or run manual ingestion from localhost. |
| NOAA21 failed | Open Notifications: the per-source error includes the exception class. A former `FileExistsError` was caused by shared landing partition names and is fixed; genuine NASA/network failures still surface. |
| Pipeline HDFS stage fails | Repair the WSL2 distribution; confirm `wsl --exec bash -lc true` succeeds, then configure HDFS/YARN. |
| Stale pipeline lock | Inspect `backend/data/pipeline/pipeline.lock`; remove it only after confirming no pipeline process is running. |
| Key leaked | Rotate the key at NASA, update `backend/.env`, restart the backend. |

---

## 12. Preserved data

`backend/data/` is intentionally retained: raw NASA snapshots, partitioned landing CSVs, SQLite database, pipeline manifests and technology manifests. Do not delete these to “reset” the UI. Historical runs and datasets are evidence for the project.
