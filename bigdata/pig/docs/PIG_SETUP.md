# Apache Pig setup and execution

Apache Pig is a data-flow platform: Pig Latin describes load, filter, group, aggregate and store operations, and Pig plans those transformations as Hadoop jobs. FIREWATCH uses Pig to prepare normalized NASA FIRMS observations in HDFS for analysis and the next Spark phase.

## Use the existing WSL2 Hadoop environment

Use the same Linux distribution and Hadoop configuration documented in [the Hadoop guide](../../../docs/HADOOP_SETUP.md). Do not install a second Hadoop cluster. First confirm that the configured WSL2 environment is available and the Phase 3 HDFS/YARN setup is healthy:

```bash
java -version
hadoop version
hdfs dfs -ls /firewatch/landing/firms
yarn node -list -all
hdfs getconf -confKey mapreduce.framework.name
```

The framework must say `yarn`; the runner rejects local mode. The landing path must contain the normalized 18-column FIREWATCH CSV header documented in [PIG_QUERIES.md](PIG_QUERIES.md).
The HDFS cluster must also provide `/tmp` with mode `1777` and the pipeline user's home directory at `/user/<WSL_USERNAME>`. The WSL setup scripts create these as the HDFS superuser.

Download the Apache Pig 0.18.0 binary distribution from the [Apache Pig release page](https://pig.apache.org/releases.html), unpack it in the WSL Linux filesystem, and add its `bin` directory to `PATH`:

```bash
export PIG_HOME="$HOME/opt/pig-0.18.0"
export PATH="$PIG_HOME/bin:$PATH"
export PIG_CLASSPATH="$($HADOOP_HOME/bin/hadoop classpath)"
pig -version
```

Pig 0.18.0 plus Hadoop 3.x and the installed Java version must be verified together in that WSL environment. The project does not download binaries or alter system setup. If Pig reports Hadoop class conflicts, use a Pig distribution/build matched to the already-configured Hadoop client rather than changing the Hadoop cluster.

## Run the full pipeline

The Python runner is in `MAPREDUCE` mode and requires reachable HDFS, a running YARN node, Pig, Hadoop, Java and the normalized landing CSV input. It generates a unique immutable HDFS output directory and updates only the convenience `latest` clean-data copy after a successful run.

```bash
cd "/mnt/c/Users/Ragnarok/Desktop/FIREWATCH 360"
export FIREWATCH_HDFS_URI=hdfs://localhost:9000  # must match Hadoop fs.defaultFS
export FIREWATCH_HDFS_ROOT=/firewatch
python3 bigdata/pig/runner/run_pig_pipeline.py
```

The runner records failed attempts too. Inspect `backend/data/pig/run-manifest.json` and the detailed log under `backend/data/pig/logs/`. HDFS runs are never overwritten; list them with:

```bash
hdfs dfs -ls /firewatch/processed/pig
hdfs dfs -cat /firewatch/processed/pig/latest/clean_detections/part-*
hdfs dfs -cat /firewatch/processed/pig/latest-successful-run.json
```

The latest-successful-run marker points to the immutable run folder. `/firewatch/processed/pig/latest/clean_detections/` is a replaceable convenience copy for Spark; run-specific outputs remain available under `run_id=...`.

## API and UI

Start the existing FastAPI and React services as described in the root README. Pig endpoints are `/api/v1/bigdata/pig/status`, `/results`, `/confidence`, `/frp-distribution`, `/day-night`, and `/hotspots`. `POST /api/v1/bigdata/pig/run` queues a run using the configured WSL/Linux environment. It follows the ingestion endpoint's loopback-only default and requires `X-Ingestion-Token` when that token is configured.

## Local tests and distributed execution

Run fixture-only tests from the backend virtual environment:

```bash
cd backend
python -m pytest ../bigdata/pig/tests -q
```

These unit tests use the explicitly synthetic `bigdata/pig/input/sample_fires.csv`; they validate expected schema and analysis rules only. They do **not** execute Pig or produce operational metrics. Only a successful runner execution against HDFS/YARN produces the manifest-backed results shown in the Big Data UI.

## Troubleshooting

- `PIG NOT CONFIGURED`: install/configure Pig in the same WSL2 distro used for Hadoop and ensure `pig` is on PATH.
- No input files/schema mismatch: inspect the HDFS landing CSV header; this pipeline deliberately reads the normalized landing format, not raw snapshot CSVs.
- YARN mode refused: set `mapreduce.framework.name=yarn` in the existing `mapred-site.xml` and verify with `hdfs getconf`.
- No running nodes/HDFS unreachable: start and inspect the existing HDFS/YARN services; this runner does not start or format a cluster.
- `Unable to obtain a temporary path`: verify `/tmp` is mode `1777` and `/user/<WSL_USERNAME>` exists with ownership for the WSL user running Pig.
- Pig/Hadoop class errors: use Hadoop-compatible Pig libraries with the existing cluster classpath; confirm Java versions match the current Hadoop setup.
- Output already exists: run IDs are unique; the pipeline will never replace a historical run folder.
