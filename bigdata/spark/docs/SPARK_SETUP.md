# PySpark setup and execution

Apache Spark performs distributed DataFrame and SQL computations across executors. PySpark is its Python API. FIREWATCH uses it for temporal activity, persistent grid hotspots, seven-day statistical baselines, satellite comparison and transparent relative activity classes. The production job reads only the canonical HDFS data written by a successful Pig run.

## Compatibility choice and verified environment

This project pins **Spark/PySpark 4.3.0** and a Hadoop 3.5+ client package. The checked project Hadoop Java dependency is 3.5.0, but Hadoop itself is not installed or reachable in this desktop environment. Windows Python 3.12 is present; `spark-submit`, PySpark, Hadoop, HDFS, YARN, and Pig are not on PATH. WSL returns `Wsl/E_ACCESSDENIED`, so the existing WSL cluster, Pig manifest and HDFS output cannot be inspected here. The project source therefore does not claim those services ran.

Apache Spark 4.3.0 supports Java 17, 21 or 25 and Python 3.11+. Hadoop 3.5 supports Java 17 server-side. Use Java 17 in the existing WSL Hadoop/Pig environment; a Windows Java 24 installation is not a supported Spark 4.3 runtime. The Spark 4.3 docs describe Hadoop 3.5+ prebuilt dependencies and YARN config requirements. [Spark 4.3.0 overview](https://spark.apache.org/docs/latest/), [Spark YARN guide](https://spark.apache.org/docs/latest/running-on-yarn), [PySpark installation](https://spark.apache.org/docs/latest/api/python/getting_started/install.html)

Do not upgrade the existing Hadoop/Pig installation to accommodate Spark. First confirm the actual versions in the same WSL distro as Hadoop:

```bash
java -version
python3 --version
hadoop version
pig -version
hdfs dfs -ls /firewatch/processed/pig/latest/clean_detections
yarn node -list -all
```

The pipeline currently expects Hadoop 3.5.0 or later and Spark 4.3.0. If the existing Hadoop build is older than 3.5, stop and select/rebuild a Spark distribution compatible with that Hadoop client; the runner refuses incompatible versions.

## Install PySpark in WSL

Use a virtual environment inside the existing WSL Linux setup. This does not install Spark globally:

```bash
cd "/mnt/c/Users/Ragnarok/Desktop/FIREWATCH 360"
python3 -m venv .venv-spark
source .venv-spark/bin/activate
python -m pip install --upgrade pip
python -m pip install -r bigdata/spark/requirements.txt
export JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64
export PATH="$JAVA_HOME/bin:$PATH"
export FIREWATCH_HDFS_URI=hdfs://localhost:9000
export FIREWATCH_HDFS_ROOT=/firewatch
hdfs getconf -confKey fs.defaultFS
spark-submit --version
```

Set `HADOOP_CONF_DIR` to the existing Hadoop `etc/hadoop` client configuration directory if it is not already available. Spark uses that config to locate HDFS and YARN. The PySpark 4.3.0 distribution is built for Hadoop 3.5+; do not use it against an older cluster without selecting a compatible Spark build.

## Run against the latest successful Pig output

The runner reads `backend/data/pig/run-manifest.json`, resolves its latest successful `output_hdfs_path`, and verifies the headerless 18-column Pig part files before submitting. It does not silently fall back to raw NASA snapshots or local CSV data.

```bash
python3 bigdata/spark/runner/spark_runner.py
```

Configurable execution example:

```bash
python3 bigdata/spark/runner/spark_runner.py \
  --master yarn \
  --hdfs-output /firewatch/processed/spark \
  --grid-resolution 1.0 \
  --min-anomaly-count 5 \
  --max-history-days 730 \
  --partitions 0
```

Optional parameters include `--hdfs-input` (explicit override), `--run-id`, `--start-date YYYY-MM-DD`, and `--end-date YYYY-MM-DD`. Historical outputs are immutable under `/firewatch/processed/spark/run_id=<RUN_ID>/`; rerunning creates a new id. The runner verifies every expected Parquet output and downloads only compact JSON summaries for FastAPI. The append-only local run history is `backend/data/spark/run-manifest.json`.

Local Spark is for explicitly labeled development only, still using configured HDFS input/output:

```bash
python3 bigdata/spark/runner/spark_runner.py --master 'local[*]' --allow-local
```

The manifest labels such a run `LOCAL DEVELOPMENT EXECUTION`; the dashboard never describes it as YARN-distributed.

## API and UI

Start the existing FastAPI and React services using the root README. Spark results are served from previously materialized manifests and JSON output summaries through `/api/v1/bigdata/spark/status`, `/results`, `/temporal`, `/hotspots`, `/anomalies`, `/satellites`, `/classification`, and `/history`. `POST /api/v1/bigdata/spark/run` uses the same loopback-only default and optional `X-Ingestion-Token` protection as manual ingestion, then launches the WSL/Linux runner.

## Tests and streaming

Run pure rule/schema tests using the project backend test environment:

```bash
cd backend
python -m pytest ../bigdata/spark/tests -q
```

The labelled fixture tests do not simulate Spark or create operational metrics. A distributed integration run requires actual PySpark, compatible Hadoop, HDFS, YARN, and a successful Pig output manifest. Structured Streaming is intentionally deferred: the current Pig handoff is batch output and no atomic, continuously arriving HDFS file contract/checkpoint lifecycle has been configured.
