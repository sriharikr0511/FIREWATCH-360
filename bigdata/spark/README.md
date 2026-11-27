# FIREWATCH 360 PySpark phase

Five PySpark DataFrame jobs consume the headerless canonical CSV produced by Pig and write Parquet analytics to HDFS. The YARN-first runner resolves the latest successful Pig run from its manifest, verifies the 18-field contract, creates unique Spark output paths, and records a manifest for each attempt. Local development requires an explicit `--master local[*] --allow-local` and is labeled separately.

See [Spark setup](docs/SPARK_SETUP.md) and [analytics/schema decisions](docs/SPARK_ANALYTICS.md). PySpark is pinned to 4.3.0 (Hadoop 3.5+ package) and requires a compatible Java/Python toolchain. This repository does not bundle a Spark runtime or claim a distributed run without a successful YARN application and output verification.
