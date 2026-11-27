# FIREWATCH 360 integrated architecture

## Data flow

NASA FIRMS provides VIIRS active-fire CSV observations. The FastAPI ingestion service validates responses, retains raw source snapshots, deduplicates observations and writes normalized data to SQLite and date-partitioned CSV. The HDFS uploader copies content-addressed landing files and records checksums. Java MapReduce aggregates landing input on YARN. Pig independently cleans that HDFS input and writes run-specific clean observations and summary datasets. PySpark reads the successful Pig run's headerless clean CSV and writes Parquet analytics to HDFS. FastAPI serves previously materialized phase and unified pipeline manifests to React.

The MapReduce and Pig branches share HDFS landing input and do not depend on each other. Spark depends on successful Pig clean output. Dashboard reads do not launch Big Data jobs.

## Service boundaries

- NASA FIRMS is the external source; its MAP_KEY stays in the backend environment.
- Python ingestion performs retrieval, validation, deduplication and local raw/landing persistence.
- HDFS stores content-addressed source files and immutable run outputs.
- Java MapReduce produces grid, satellite and hourly aggregations.
- Pig cleans HDFS records and derives confidence, FRP, day/night and hotspot views.
- Spark performs temporal, persistent hotspot, statistical anomaly, satellite and activity classification jobs.
- FastAPI coordinates executions and serves manifests/results; React presents stage state and analytical outputs.

## Execution evidence

The central manifest is backend/data/pipeline/run-manifest.json; each technology keeps its own manifest. Pipeline records link to technology manifest paths and actual stage run IDs. SUCCESS requires successful ingestion, HDFS upload, MapReduce, Pig and Spark stages. A partial result is not promoted to success. REUSED in a retry means a previously successful stage is linked from the parent run.

The source tree contains runners, but successful distributed execution is established only by recorded manifests and verified outputs. This workstation previously could not access WSL and did not have Hadoop, Pig or Spark tools available; consult the live manifest rather than assuming the phases ran here.
