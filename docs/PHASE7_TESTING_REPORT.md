# FIREWATCH 360 — Phase 7 testing and optimisation report

Date: 16 November 2026  
Environment: Windows, Git Bash/PowerShell, Python 3.12.4, Node 24.13.1, SQLite

## 1. Result summary

| Area | Result |
|---|---|
| Backend test suite | **34 passed** in 26.45s |
| Pig/Spark source tests | **16 passed** in 0.23s |
| Hadoop Java tests | **Not run** — Maven is not installed on this machine |
| Frontend production build | **Succeeded** (`tsc -b && vite build`) |
| FastAPI health | **Healthy** |
| Live NASA ingestion | **Success**; NOAA21 collision fixed |
| Confidence regression | Fixed and covered by tests |
| Credential exposure | Key absent from bundle, logs and tracked files |
| Hadoop/Pig/Spark execution | **Not verified** — WSL bash unavailable |
| Browser interaction pass | Passed; no console errors, all API calls 200 |
| Startup scripts | Verified idempotent: healthy backend/frontend detected and reused, duplicate bind refused |

## 2. Backend tests

Command:

```bash
cd backend
./.venv/Scripts/python.exe -m pytest -q
```

Result:

```text
..................................                                       [100%]
34 passed in 26.45s
```

Pig and Spark tests:

```text
backend/.venv/Scripts/python.exe -m pytest bigdata/pig/tests bigdata/spark/tests -q
16 passed in 0.23s
```

Coverage added or strengthened:

- confidence distribution with only high/nominal rows, empty datasets, and all `h/n/l` aliases;
- confidence distribution remaining overall while a confidence filter is active;
- valid/invalid parameters for detections, `/summary` and every analytics endpoint;
- ingestion outcome classification (`SUCCESS_WITH_RECORDS`, `SUCCESS_EMPTY`, `FAILED`);
- exact, redacted failure detail persisted to `ingestion_runs.source_results`;
- multiple sources writing new rows for the same acquisition date without a filename collision;
- credential redaction of URL path segments, key/value pairs and explicit secrets;
- existing ingestion, FIRMS client, pipeline retry, Hadoop/Pig/Spark manifest and security tests.

## 3. NOAA21 diagnosis and resolution

### Root cause

The live run captured the exact error that the previous generic handler hid:

```text
FileExistsError: [Errno 17] File exists:
.../backend/data/landing/firms/acq_date=2026-11-16/part-<run-id>.csv
```

Every source in one collection shares the same run ID. `_write_partitioned` named the landing file `part-<run_id>.csv`, so the first source with new rows created it and the next source with new rows for the same date crashed. That is why the failure was intermittent and why it appeared on NOAA21 (the last source) only when an earlier source had new rows. When earlier sources returned only existing records, no file was written and NOAA21 succeeded.

### Fix

Partition files are now source-specific:

```text
part-<run_id>-<source>.csv
```

A regression test writes new rows from all three sources into the same date and asserts three distinct partitions.

### Verification with real NASA data

A live collection after the fix returned:

```text
status success inserted 0 existing 66039
  VIIRS_SNPP_NRT   SUCCESS_EMPTY        records 0
  VIIRS_NOAA20_NRT SUCCESS_WITH_RECORDS records 35052
  VIIRS_NOAA21_NRT SUCCESS_WITH_RECORDS records 30987
```

Run ID: `eee49a3b6d114fc8bddf3871d348de50`.

`SUCCESS_EMPTY` for SNPP is correct: NASA answered validly with no rows for that window. It is no longer ambiguous with a failure.

## 4. Confidence analytics

`/api/v1/analytics/confidence` now:

- initialises `high`, `nominal` and `low` to zero before aggregation;
- normalises legacy `h/n/l` values in SQL;
- uses safe lookups — no `counts[category]` KeyError path;
- ignores the `confidence` filter by design (overall distribution) while respecting scope, date range, source, minimum FRP and illumination;
- returns exactly:

```json
[
  {"confidence":"high","detections":0},
  {"confidence":"nominal","detections":0},
  {"confidence":"low","detections":0}
]
```

Regression tests cover subset-only, empty and filtered cases.

## 5. Credential hygiene

| Check | Result |
|---|---|
| `backend/.env` tracked by Git | No |
| MAP_KEY present in `dist/` bundle | No |
| MAP_KEY present in captured backend logs | No |
| HTTPX request logging suppressed | Yes |
| Logging redaction filter installed | Yes |
| FIRMS URL key-path redaction | Yes |
| Error-detail redaction | Yes |
| CORS restricted to configured frontend origins | Yes |

**Action required by the operator:** the key that appeared in an earlier terminal transcript must be rotated manually at the NASA FIRMS portal and updated in `backend/.env`.

## 6. Performance measurements

Local loopback, 4 samples per endpoint, after ingestion completed. Database total 143,788 observations; 66,039 in the 24-hour window.

| Endpoint | Median | Range | Payload |
|---|---:|---:|---:|
| `/api/health` | 27.9 ms | 9.9–293.9 ms | 81 B |
| `/api/v1/system/status` | 325.5 ms | 194–418 ms | 1.6 KB |
| `/api/v1/summary?hours=24` | 0.50 s | 0.50–3.90 s | 201 B |
| `/api/v1/detections?hours=24&limit=5000` | 0.51 s | 0.51–2.79 s | 2.2 MB |
| `/api/v1/analytics/confidence?hours=24` | 0.47 s | 0.36–2.32 s | 124 B |
| `/api/v1/analytics/hourly?hours=24` | 0.81 s | 0.65–1.05 s | 815 B |
| `/api/v1/intelligence/overview` | 309 ms | 276–1201 ms | 1.6 KB |
| `/api/v1/pipeline/history` | 24 ms | 12–28 ms | 3.4 KB |

Direct SQLite execution of the same aggregate is ~120–150 ms and uses `idx_detections_acquired`. The larger API timings are dominated by machine load and Windows antivirus/process contention; the repository also contains stale Python test processes from earlier sessions. No index change produced a measurable improvement, so none was claimed. The database query plans already use the acquisition-date index.

Initial dashboard load issues ten API requests in parallel (status, detections, summary and seven analytics); the browser completed all of them with HTTP 200 and no console errors.

Production bundle:

```text
dist/index.html                    0.65 kB
dist/assets/index.css             77.42 kB
dist/assets/icons.js              19.18 kB
dist/assets/maps.js              189.84 kB
dist/assets/index.js             331.04 kB
dist/assets/charts.js            438.13 kB
```

## 7. Browser verification

Verified in the running application:

- live mode loaded 66,821 detections, real NOAA-20/NOAA-21 mixes and 5,000 mapped observations;
- notification drawer listed real partial-ingestion, empty-source, NOAA21-error and pipeline-error alerts; Mark all read updated the badge and persisted to `localStorage`;
- environment menu switched Auto → Demo, relabelled the workspace, used only sample rows and persisted the choice;
- Analyst Workspace generated a numeric brief, filters and JSON/CSV export controls, and labelled batch analytics `ANALYTICS NOT RUN`;
- Big Data sub-navigation opened Pipeline, Hadoop, Pig, Spark, Data Lineage and Execution History;
- lineage rendered five stages with real statuses `SUCCEEDED, FAILED, SKIPPED, SKIPPED, SKIPPED`;
- Hadoop/Pig/Spark pages displayed `NOT CONFIGURED` / `NOT RUN` without invented metrics;
- Help Centre opened 12 topics and search narrowed “NOAA21” to one topic;
- Preferences saved Compact density, applied `.shell.compact`, stored the preference and changed refresh interval;
- responsive layout at 1440×900 and narrow viewports;
- `start-backend.ps1` and `start-frontend.ps1` detected the already-running healthy services and exited 0 instead of starting duplicates, including on this Windows stack where listeners are invisible to `Get-NetTCPConnection`/`netstat` (HTTP and bind probes are used as fallbacks).

## 8. Known limitations

1. **No distributed execution on this machine.** `wsl.exe` is present but `bash` cannot execute. HDFS upload fails and MapReduce/Pig/Spark were never run here. The UI reports this honestly. Maven is also absent, so the Hadoop Java unit tests could not be executed; only their source and fixtures are present.
2. **Pipeline lock/manifest state is real.** The failed run remains in history; do not delete it to make the UI look successful.
3. **NASA availability.** Live ingestion depends on NASA FIRMS quota and network. Empty responses are valid and classified separately.
4. **MAP_KEY rotation** is a manual operator action and cannot be completed by the application.
5. **Performance variance** is significant under current machine load; measurements should be repeated on a quiet machine before further optimisation.
6. Existing stale Python test processes were observed from earlier sessions. They were not terminated because ownership was not established in this turn; stop them manually after inspection if they affect measurements.

## 9. Files changed for this phase

Backend:

- `app/routers/analytics.py` — stable overall confidence distribution and aliases;
- `app/routers/detections.py`, `app/main.py` — consistent validation;
- `app/database/repository.py`, `app/database/connection.py` — confidence normalisation, `source_results`, `run_id` exposure, migration;
- `app/services/ingestion_service.py` — outcome classification, source-specific partitions, SQLite retry, safe detail;
- `app/services/security.py` — redaction filter and safe error details;
- `app/services/firms_client.py` — broader transient HTTP retry;
- `app/config.py` — configurable CORS origins.

Frontend:

- `src/App.tsx` — environment menu, notification bell, help/preferences, analyst page, Big Data workspace, preference effects;
- `src/components/BigDataWorkspace.tsx`, `LineageExplorer.tsx`, `ExecutionHistory.tsx`;
- `src/components/NotificationCentre.tsx`, `DemoEnvironment.tsx`, `HelpCentre.tsx`, `Preferences.tsx`, `AnalystWorkspace.tsx`;
- `src/hooks/useNotificationFeed.ts`, `usePersistentState.ts`;
- `src/types/preferences.ts`, `src/workspace.css`;
- `src/services/api.ts` — exported base URL and source-result types.

Scripts and docs:

- `scripts/start-backend.ps1`, `start-frontend.ps1`, `start-firewatch.ps1`, `start-backend.sh`, `start-frontend.sh`;
- `docs/PROJECT_SETUP.md`, this report, `docs/PIPELINE_EXECUTION.md` start commands.
