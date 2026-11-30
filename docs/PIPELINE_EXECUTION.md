# Unified pipeline execution

## Preconditions

Configure backend/.env with a valid FIRMS_MAP_KEY and existing ingestion settings. In the same WSL/Linux distribution, configure compatible Java, Hadoop HDFS, YARN, Pig and Spark/PySpark. Follow Hadoop setup, Pig setup and Spark setup docs. Confirm YARN has running workers and HDFS is reachable.

## Start services

Windows PowerShell terminal 1 (from the project root):

    .\scripts\start-backend.ps1

Windows PowerShell terminal 2:

    .\scripts\start-frontend.ps1 -BackendPort 8901

Or start both with one command:

    .\scripts\start-firewatch.ps1

Open http://localhost:8899 and choose **Big Data Processing → Pipeline**. The scripts keep `VITE_API_BASE_URL` synchronised with the backend port and refuse to start a duplicate instance on an occupied port.

## Trigger and monitor

On localhost, the UI can start a run without a token when INGESTION_TRIGGER_TOKEN is empty. If configured, enter the token in the password field; it is sent only as a request header and is not embedded in the frontend bundle or persisted by the UI.

    curl -X POST http://127.0.0.1:8901/api/v1/pipeline/run
    curl http://127.0.0.1:8901/api/v1/pipeline/status
    curl http://127.0.0.1:8901/api/v1/pipeline/history

Use the returned run_id:

    curl http://127.0.0.1:8901/api/v1/pipeline/runs/RUN_ID
    curl http://127.0.0.1:8901/api/v1/pipeline/runs/RUN_ID/lineage
    curl http://127.0.0.1:8901/api/v1/intelligence/overview

To retry failed stages, submit the earlier run ID:

    curl -X POST "http://127.0.0.1:8901/api/v1/pipeline/run?retry_run_id=RUN_ID"

Successful prerequisite stages are linked as REUSED; the retry receives a new pipeline ID and reruns failed stages plus required descendants. HDFS upload is checksum-idempotent. Do not delete manifests or HDFS run folders to force retries.

## Download reports

- JSON: /api/v1/intelligence/report?format=json
- CSV: /api/v1/intelligence/report?format=csv
- PDF: /api/v1/intelligence/report?format=pdf

JSON includes pipeline history and metric availability. CSV exports consolidated metrics. PDF summarizes execution metadata, metrics and limitations. Missing results are not replaced with demonstration values.

## Stage order and failures

The orchestrator performs NASA collection and idempotent HDFS landing upload, then runs MapReduce and Pig against the same HDFS input. MapReduce failure does not block the independent Pig branch; Spark only starts after Pig succeeds. A failed prerequisite produces a recorded SKIPPED downstream status. Calls use argument arrays, shared FIREWATCH_RUN_ID, execution-specific paths and a timeout; API callers cannot supply shell commands or arbitrary paths.

The API rejects overlapping pipeline runs. If the scheduled startup or interval collection is already using the ingestion service, the pipeline waits for that collection to finish before starting its own. On Windows, WSL commands use a temporary space-free link to the project so Hadoop local upload/download paths continue to work when the Windows project folder contains spaces. The HDFS stage waits up to three minutes for HDFS to leave safe mode and two minutes for a running YARN worker; readiness failures are recorded with an actionable stage error. Later stages repeat that wait only when a retry reused the HDFS stage.

## Run time

This is a batch workflow: it fetches NASA data and then submits many separate jobs to YARN, so expect minutes, not seconds. The run button returns immediately and the panel refreshes stage states while it works. The first run is the slowest (Maven build and a full upload of existing landing files). Each stage is stopped after 30 minutes (`FIREWATCH_STAGE_TIMEOUT`, in seconds) and its YARN applications are killed. A stage that makes no progress usually means the cluster is not sized; see [Hadoop setup](HADOOP_SETUP.md#memory-sizing-required).

SUCCESS means every required stage succeeded. PARTIALLY_COMPLETED records usable independent outputs alongside failures.
