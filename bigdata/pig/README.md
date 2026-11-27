# FIREWATCH 360 Apache Pig phase

The five Pig Latin scripts and master pipeline under `scripts/` perform actual HDFS-side cleaning and analytics. They accept the normalized landing CSVs created by the existing Python ingestion service. `runner/run_pig_pipeline.py` enforces YARN MapReduce execution, validates the input schema, assigns unique immutable run paths, verifies outputs, downloads only small aggregates for FastAPI, and records truthful counters in a JSON manifest. `runner/collect_pig_metrics.py` obtains counts from actual HDFS part files.

See [Pig setup](docs/PIG_SETUP.md) and [queries/output schemas](docs/PIG_QUERIES.md). The sample CSV is synthetic and is used only by fixture tests. Pig/HDFS/YARN execution is not implied by the existence of these files.
