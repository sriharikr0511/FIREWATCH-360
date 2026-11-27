# Data lineage and execution manifests

## Manifest locations

- Unified executions: backend/data/pipeline/run-manifest.json
- Normalized NASA snapshots and landing files: backend/data/raw/firms/ and backend/data/landing/firms/
- HDFS upload checksums: FIREWATCH_HDFS_ROOT/metadata/manifests/hdfs_upload_manifest.jsonl
- Hadoop runs: backend/data/hadoop/run-manifest.json
- Pig runs: backend/data/pig/run-manifest.json
- Spark runs: backend/data/spark/run-manifest.json

Each pipeline run has a unique orchestration ID propagated to MapReduce, Pig and Spark. NASA ingestion retains its own database execution ID; the central record links that source execution ID. When retrying, successful stages are linked with their original IDs and reused_from; failed stages and descendants receive the retry ID.

## Lineage API

GET /api/v1/pipeline/runs/{run_id}/lineage returns stage order, status, technology execution IDs, paths, record counts where reported, processing times, software-version labels and manifest references. Missing information stays unavailable. A manifest path alone does not establish success; successful stage status is recorded only after its runner verifies outputs.

## Meaning and limits

The raw NASA response is retained locally, then normalized and deduplicated into SQLite and CSV landing partitions. HDFS upload uses SHA-256 content addressing. Hadoop and Pig consume HDFS landing files. Spark consumes the successful Pig output selected through its manifest. The final intelligence API combines only completed manifest-backed outputs. Satellite rows are observations and do not necessarily correspond one-to-one with independent fires.
