# Testing and evidence guide

## Unit tests

Run backend tests from backend:

    python -m pytest tests -q

Run Spark and Pig tests from the repository root:

    python -m pytest bigdata/spark/tests -q
    python -m pytest bigdata/pig/tests -q

Fixture tests do not claim NASA collection, HDFS upload, YARN, Pig or Spark execution.

## Local integration

FastAPI TestClient tests verify API shapes, manifest persistence and security/error handling. Check the frontend bundle with:

    npm run build

Spark rule tests do not execute Spark unless a compatible runtime is separately installed.

## Distributed/end-to-end evidence

An HDFS/YARN integration run requires the configured WSL/Linux cluster, NASA landing data, MapReduce and Pig outputs, then a Spark YARN application. Confirm:

1. Each technology manifest has the pipeline run ID, or a linked parent ID for reused stages.
2. HDFS paths contain verified outputs and success markers/part files.
3. Pig manifest identifies the clean schema and path consumed by Spark.
4. Spark manifest contains the actual YARN application ID, execution mode and verified Parquet paths.
5. Unified status is SUCCESS; partial or failed runs are never represented as full pipeline success.

If services are unavailable, report that limitation. Source code, fixtures and a successful frontend build do not prove a distributed run.

## Current verified results (16 November 2026)

- Backend suite: 34 passed (`backend/.venv/Scripts/python.exe -m pytest -q`).
- Pig and Spark source tests: 16 passed (`pytest bigdata/pig/tests bigdata/spark/tests -q`).
- Frontend production build: succeeded.
- Live NASA collection: success; `VIIRS_SNPP_NRT` = SUCCESS_EMPTY, NOAA-20 and NOAA-21 = SUCCESS_WITH_RECORDS.
- Hadoop Java tests: not run because Maven is not installed.
- Distributed execution: not verified because WSL cannot execute bash on this machine; the pipeline is recorded as FAILED at HDFS and downstream stages as SKIPPED.

See [PHASE7_TESTING_REPORT.md](PHASE7_TESTING_REPORT.md) for measurements, root-cause evidence and limitations.
