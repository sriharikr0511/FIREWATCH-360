# Hadoop HDFS and YARN setup on Windows with WSL2

FIREWATCH's Java MapReduce code is designed for Hadoop 3.5.0 and Java 17. Hadoop services should run inside Linux/WSL2. This guide does not install or configure system software automatically.

## 1. Prepare Ubuntu in WSL2

In an elevated PowerShell terminal, install WSL/Ubuntu if needed, then reboot if Windows requests it:

```powershell
wsl --install -d Ubuntu
```

Open Ubuntu and install Java 17, Maven, Python and SSH tools:

```bash
sudo apt update
sudo apt install -y openjdk-17-jdk maven python3 python3-venv openssh-client rsync
export JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64
export PATH="$JAVA_HOME/bin:$PATH"
java -version
mvn -version
```

The pipeline starts a fresh WSL login shell for each batch stage. It derives `JAVA_HOME` from the WSL Java executable on `PATH` when unset, and ignores a Windows-style `JAVA_HOME` that cannot be used inside Linux; ensure that `java` resolves to the supported Java 17 installation.

Download the Apache Hadoop 3.5.0 binary distribution from Apache's official download/archive pages and extract it under your Linux home, such as `$HOME/opt/hadoop-3.5.0`. Set `HADOOP_HOME` to that path and add `$HADOOP_HOME/bin` and `$HADOOP_HOME/sbin` to `PATH`. Keep data directories inside the Linux filesystem rather than `/mnt/c` for HDFS performance.

## 2. Configure a single-node pseudo-distributed cluster

Create Linux-local directories such as `$HOME/hadoop-data/namenode` and `$HOME/hadoop-data/datanode`. Configure these files under `$HADOOP_HOME/etc/hadoop`:

`core-site.xml`:

```xml
<configuration><property><name>fs.defaultFS</name><value>hdfs://localhost:9000</value></property></configuration>
```

`hdfs-site.xml` (replace the example home path with your actual Linux home):

```xml
<configuration>
  <property><name>dfs.replication</name><value>1</value></property>
  <property><name>dfs.namenode.name.dir</name><value>file:///home/USER/hadoop-data/namenode</value></property>
  <property><name>dfs.datanode.data.dir</name><value>file:///home/USER/hadoop-data/datanode</value></property>
</configuration>
```

`mapred-site.xml`:

```xml
<configuration>
  <property><name>mapreduce.framework.name</name><value>yarn</value></property>
  <property><name>mapreduce.application.classpath</name><value>$HADOOP_MAPRED_HOME/share/hadoop/mapreduce/*:$HADOOP_MAPRED_HOME/share/hadoop/mapreduce/lib/*</value></property>
</configuration>
```

`yarn-site.xml` for a single node:

```xml
<configuration>
  <property><name>yarn.nodemanager.aux-services</name><value>mapreduce_shuffle</value></property>
  <property><name>yarn.nodemanager.env-whitelist</name><value>JAVA_HOME,HADOOP_COMMON_HOME,HADOOP_HDFS_HOME,HADOOP_CONF_DIR,HADOOP_YARN_HOME,HADOOP_MAPRED_HOME</value></property>
</configuration>
```

### Memory sizing (required)

The two snippets above only select YARN; they do not size it. A small NodeManager with Hadoop's default container sizes lets one ApplicationMaster take the whole node, so no map task ever starts and the stage hangs. With Hadoop at `/opt/hadoop-3.5.0` (or with `HADOOP_HOME` set in `/etc/profile.d/firewatch-bigdata.sh`), run this from the project folder in WSL:

```bash
sudo bash scripts/tune-cluster.sh
```

It rewrites `mapred-site.xml` and `yarn-site.xml`, allows two ApplicationMasters at once (MapReduce and Pig run side by side), limits the daemon heaps, restarts the four services and uploads the Spark jars to `/firewatch/spark/` so each Spark run does not upload them again. Run it again after installing or upgrading Spark.

On a machine with 8 GB of RAM, give WSL more than its default half by creating `%UserProfile%\.wslconfig` and then running `wsl --shutdown`:

```ini
[wsl2]
memory=5GB
swap=4GB
```

Set `JAVA_HOME` in `$HADOOP_HOME/etc/hadoop/hadoop-env.sh`. Format the NameNode **only for a brand-new cluster with an empty namenode directory**:

```bash
hdfs namenode -format
start-dfs.sh
start-yarn.sh
yarn node -list -all
hdfs dfs -mkdir -p /firewatch
hdfs dfs -mkdir -p /tmp /user/WSL_USERNAME
hdfs dfs -chmod 1777 /tmp
hdfs dfs -chown WSL_USERNAME:WSL_GROUP /user/WSL_USERNAME
```

Run the HDFS directory commands as the HDFS superuser; replace `WSL_USERNAME` and `WSL_GROUP` with the Linux account and primary group used by the pipeline. The service and setup scripts create these standard temp and user-home directories automatically.

Never format an existing NameNode: formatting discards its namespace metadata. A one-node cluster is for development, not production resilience.

## 3. Access the Windows project from WSL

The project is available at `/mnt/c/Users/Ragnarok/Desktop/FIREWATCH 360`. Use Java 17 and Maven in Ubuntu. If accessing the source on `/mnt/c` is slow, copy the repository to the Linux filesystem first; preserve any uncommitted changes.

```bash
cd "/mnt/c/Users/Ragnarok/Desktop/FIREWATCH 360"
export JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64
export PATH="$JAVA_HOME/bin:$PATH:$HOME/opt/hadoop-3.5.0/bin:$HOME/opt/hadoop-3.5.0/sbin"
export FIREWATCH_HDFS_URI=hdfs://localhost:9000
export FIREWATCH_HDFS_ROOT=/firewatch
python3 bigdata/hadoop-mapreduce/scripts/run_mapreduce.py
```

The runner checks Java/Maven/Hadoop/HDFS/YARN, requires `mapreduce.framework.name=yarn` and at least one running YARN node, builds the Java package when its sources have changed (without running its tests), uploads the existing normalized landing CSVs, and launches grid, satellite, and hourly jobs. It refuses to overwrite existing outputs. Inspect outputs and HDFS upload manifest with:

```bash
hdfs dfs -cat '/firewatch/processed/hadoop/grid/run=*/part-*'
hdfs dfs -cat /firewatch/metadata/manifests/hdfs_upload_manifest.jsonl
```

The JSON run history is written to `backend/data/hadoop/run-manifest.json`; downloaded Hadoop CSV output is under `backend/data/hadoop/runs/`. The FastAPI endpoints under `/api/v1/bigdata/hadoop/` expose only completed run metadata and those real outputs. Without cluster prerequisites or a completed run, the UI reports `HADOOP NOT CONFIGURED` / `NOT RUN`.

## Troubleshooting

- `wsl` access denied: enable WSL/virtualization in Windows features and launch Ubuntu with an account allowed to use it; the project runner cannot fix a Windows-level WSL permission issue.
- No YARN nodes: check `yarn-site.xml`, start the ResourceManager and NodeManager, and inspect `$HADOOP_HOME/logs`.
- Jobs stay `ACCEPTED`, sit at `map 0%`, or Spark logs "Initial job has not accepted any resources": YARN is out of memory. Run `sudo bash scripts/tune-cluster.sh`, then check `yarn application -list` for old applications and stop them with `yarn application -kill <id>`.
- `$'\r': command not found` from a `.sh` file: it was checked out with Windows line endings. `.gitattributes` prevents this for new checkouts; fix an old one with `sed -i 's/\r$//' <file>`.
- Local mode refused: ensure `mapreduce.framework.name=yarn` resolves from `hdfs getconf -confKey mapreduce.framework.name`.
- Missing Hadoop classes: use matching Hadoop 3.5.0 client binaries/configuration and cluster libraries.
- HDFS upload failure: verify `hdfs dfs -ls /`, permissions, and that `FIREWATCH_HDFS_URI` matches `fs.defaultFS`.
- Pig cannot obtain a temporary path or is denied access at `/`: as the HDFS superuser, create `/tmp` with mode `1777` and `/user/<WSL_USERNAME>` owned by the WSL account running the pipeline.
- A malformed input row is skipped and counted; malformed FRP remains a valid detection with an invalid-FRP counter.
