#!/usr/bin/env bash
# Size the single-node YARN cluster so FIREWATCH jobs can actually be scheduled.
#
# Run as root inside WSL, from the project folder:
#     sudo bash scripts/tune-cluster.sh
# Safe to run again. --config-only writes the files without restarting services.
#
# Why: with a 2 GB NodeManager and Hadoop's default container sizes, the job's
# ApplicationMaster takes the whole node, no map task can start, and the job
# sits there until the stage times out.
set -euo pipefail

CONFIG_ONLY=${1:-}
if [ -f /etc/profile.d/firewatch-bigdata.sh ]; then
  # The profile references variables that may be unset.
  set +u; . /etc/profile.d/firewatch-bigdata.sh; set -u
fi
HADOOP_HOME=${HADOOP_HOME:-/opt/hadoop-3.5.0}
CONF="$HADOOP_HOME/etc/hadoop"
[ -d "$CONF" ] || { echo "Hadoop configuration not found at $CONF" >&2; exit 1; }

total_mb=$(awk '/^MemTotal:/ {print int($2/1024)}' /proc/meminfo)
# Leave room for the Hadoop daemons, the job clients and the OS.
node_mb=$(( total_mb - 1536 ))
[ "$node_mb" -lt 3072 ] && node_mb=3072
[ "$node_mb" -gt 8192 ] && node_mb=8192
cores=$(nproc)
echo "WSL memory ${total_mb} MB, YARN gets ${node_mb} MB and ${cores} vcores"
if [ "$total_mb" -lt 4600 ]; then
  echo "WARNING: WSL has little memory. Add this to %UserProfile%\\.wslconfig on Windows,"
  echo "         then run 'wsl --shutdown':   [wsl2]  memory=5GB  swap=4GB"
fi

cat > "$CONF/mapred-site.xml" <<'XML'
<configuration>
  <property><name>mapreduce.framework.name</name><value>yarn</value></property>
  <property><name>mapreduce.application.classpath</name><value>{{HADOOP_MAPRED_HOME}}/share/hadoop/mapreduce/*,{{HADOOP_MAPRED_HOME}}/share/hadoop/mapreduce/lib/*</value></property>
  <property><name>yarn.app.mapreduce.am.resource.mb</name><value>768</value></property>
  <property><name>yarn.app.mapreduce.am.command-opts</name><value>-Xmx576m</value></property>
  <property><name>mapreduce.map.memory.mb</name><value>512</value></property>
  <property><name>mapreduce.map.java.opts</name><value>-Xmx410m</value></property>
  <property><name>mapreduce.reduce.memory.mb</name><value>768</value></property>
  <property><name>mapreduce.reduce.java.opts</name><value>-Xmx576m</value></property>
  <property><name>mapreduce.task.io.sort.mb</name><value>100</value></property>
  <!-- Small jobs run inside the ApplicationMaster instead of waiting for two
       more containers to start. Larger jobs are unaffected. -->
  <property><name>mapreduce.job.ubertask.enable</name><value>true</value></property>
  <!-- Pig asks the history server for the result of every finished job. -->
  <property><name>mapreduce.jobhistory.address</name><value>localhost:10020</value></property>
  <!-- Do not let reducers occupy memory while maps are still waiting for it. -->
  <property><name>mapreduce.job.reduce.slowstart.completedmaps</name><value>0.8</value></property>
</configuration>
XML

cat > "$CONF/yarn-site.xml" <<XML
<configuration>
  <property><name>yarn.nodemanager.aux-services</name><value>mapreduce_shuffle</value></property>
  <property><name>yarn.nodemanager.env-whitelist</name><value>JAVA_HOME,HADOOP_COMMON_HOME,HADOOP_HDFS_HOME,HADOOP_CONF_DIR,HADOOP_YARN_HOME,HADOOP_MAPRED_HOME</value></property>
  <property><name>yarn.nodemanager.resource.memory-mb</name><value>$node_mb</value></property>
  <property><name>yarn.nodemanager.resource.cpu-vcores</name><value>$cores</value></property>
  <property><name>yarn.scheduler.minimum-allocation-mb</name><value>256</value></property>
  <property><name>yarn.scheduler.maximum-allocation-mb</name><value>$node_mb</value></property>
  <property><name>yarn.nodemanager.pmem-check-enabled</name><value>false</value></property>
  <property><name>yarn.nodemanager.vmem-check-enabled</name><value>false</value></property>
  <property><name>yarn.nodemanager.local-dirs</name><value>/opt/hadoop-data/yarn-local</value></property>
  <property><name>yarn.nodemanager.log-dirs</name><value>/opt/hadoop-data/yarn-log</value></property>
</configuration>
XML

# MapReduce and Pig run side by side, so two ApplicationMasters must fit. The
# default limit (10% of the cluster) makes one wait for the other.
python3 - "$CONF/capacity-scheduler.xml" <<'PY'
import sys, xml.etree.ElementTree as ET
path, name, value = sys.argv[1], "yarn.scheduler.capacity.maximum-am-resource-percent", "0.5"
tree = ET.parse(path)
root = tree.getroot()
for item in root.findall("property"):
    if item.findtext("name") == name:
        item.find("value").text = value
        break
else:
    item = ET.SubElement(root, "property")
    ET.SubElement(item, "name").text = name
    ET.SubElement(item, "value").text = value
tree.write(path, encoding="utf-8", xml_declaration=True)
PY

# Cap the four daemons so they do not each claim a quarter of the machine.
if ! grep -q 'FIREWATCH daemon heaps' "$CONF/hadoop-env.sh"; then
  cat >> "$CONF/hadoop-env.sh" <<'ENV'
# FIREWATCH daemon heaps
export HDFS_NAMENODE_OPTS="-Xmx384m ${HDFS_NAMENODE_OPTS:-}"
export HDFS_DATANODE_OPTS="-Xmx256m ${HDFS_DATANODE_OPTS:-}"
export YARN_RESOURCEMANAGER_OPTS="-Xmx384m ${YARN_RESOURCEMANAGER_OPTS:-}"
export YARN_NODEMANAGER_OPTS="-Xmx256m ${YARN_NODEMANAGER_OPTS:-}"
ENV
fi

if [ "$CONFIG_ONLY" = "--config-only" ]; then
  echo "Configuration written."
  exit 0
fi

echo "Restarting Hadoop services..."
if systemctl cat firewatch-yarn-resourcemanager >/dev/null 2>&1; then
  # Without the job history server, Pig reports successful jobs as failed.
  cat > /etc/systemd/system/firewatch-mapred-historyserver.service <<UNIT
[Unit]
Description=FIREWATCH MapReduce Job History Server
After=firewatch-hdfs-namenode.service firewatch-hdfs-datanode.service

[Service]
Type=simple
User=root
Environment=JAVA_HOME=${JAVA_HOME:-/usr/lib/jvm/java-17-openjdk-amd64}
Environment=HADOOP_HOME=$HADOOP_HOME
Environment=HADOOP_CONF_DIR=$CONF
Environment=MAPRED_HISTORYSERVER_OPTS=-Xmx256m
ExecStart=$HADOOP_HOME/bin/mapred historyserver
Restart=on-failure
RestartSec=5

[Install]
WantedBy=multi-user.target
UNIT
  systemctl daemon-reload
  systemctl enable --quiet firewatch-mapred-historyserver
  systemctl restart firewatch-hdfs-namenode firewatch-hdfs-datanode \
                    firewatch-yarn-resourcemanager firewatch-yarn-nodemanager \
                    firewatch-mapred-historyserver
else
  for daemon in "mapred historyserver" "yarn nodemanager" "yarn resourcemanager" "hdfs datanode" "hdfs namenode"; do
    set -- $daemon
    "$HADOOP_HOME/bin/$1" --daemon stop "$2" || true
  done
  for daemon in "hdfs namenode" "hdfs datanode" "yarn resourcemanager" "yarn nodemanager" "mapred historyserver"; do
    set -- $daemon
    "$HADOOP_HOME/bin/$1" --daemon start "$2"
  done
fi

ready=0
for _ in $(seq 1 60); do
  if "$HADOOP_HOME/bin/hdfs" dfsadmin -safemode get 2>/dev/null | grep -q 'OFF'; then ready=1; break; fi
  sleep 3
done
[ "$ready" -eq 1 ] || { echo "HDFS did not leave safe mode" >&2; exit 1; }

# Upload the Spark jars once so spark-submit does not re-upload them every run.
if [ -n "${SPARK_HOME:-}" ] && [ -d "$SPARK_HOME/jars" ]; then
  archive=/tmp/spark-jars-4.3.0.zip
  python3 - "$SPARK_HOME/jars" "$archive" <<'PY'
import sys, zipfile
from pathlib import Path
with zipfile.ZipFile(sys.argv[2], "w", zipfile.ZIP_STORED) as bundle:
    for jar in sorted(Path(sys.argv[1]).glob("*.jar")):
        bundle.write(jar, jar.name)
PY
  "$HADOOP_HOME/bin/hdfs" dfs -mkdir -p /firewatch/spark
  "$HADOOP_HOME/bin/hdfs" dfs -put -f "$archive" /firewatch/spark/
  "$HADOOP_HOME/bin/hdfs" dfs -chmod -R 755 /firewatch/spark
  rm -f "$archive"
  echo "Spark jar archive uploaded."
else
  echo "Spark not found; run this script again after installing Spark."
fi

"$HADOOP_HOME/bin/yarn" node -list -all
echo "Cluster tuned."
