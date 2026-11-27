# FIREWATCH Hadoop MapReduce

Java 17 MapReduce jobs aggregate the real normalized FIRMS CSV landing files into spatial grid cells, satellite sources, and UTC acquisition hours. CSV input is header-aware and accepts both FIREWATCH normalized and NASA raw layouts. Invalid observations are counted and skipped; missing or malformed FRP does not discard an otherwise valid detection. Output CSVs include a header row.

The three jobs are real Hadoop jobs and the driver refuses local framework mode. HDFS uploads use SHA-256 object names and an HDFS JSONL manifest to avoid duplicate uploads. Outputs are immutable per run; a local run manifest indexes jobs and counters for the API.

See [the WSL Hadoop setup guide](../../docs/HADOOP_SETUP.md). From WSL, after configuring HDFS and YARN:

```bash
python3 bigdata/hadoop-mapreduce/scripts/run_mapreduce.py
```

Tests use only isolated test fixtures and never touch production landing data. Build and tests require Maven and a Java 17 toolchain. A successful local build is not evidence that a Hadoop cluster ran the jobs; HDFS/YARN results appear after a real cluster execution.
