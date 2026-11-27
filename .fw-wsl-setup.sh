#!/usr/bin/env bash
set -euo pipefail

LOG=/opt/firewatch/setup.log
mkdir -p /opt/firewatch
exec >>"$LOG" 2>&1
echo "=== [$(date -Is)] stage: apt ==="

export DEBIAN_FRONTEND=noninteractive
apt-get update -qq
apt-get install -y -qq openjdk-17-jdk-headless maven python3-venv python3-pip curl
echo "apt ok: $(java -version 2>&1 | head -1)"

export JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64
HADOOP_VERSION=3.5.0
export HADOOP_HOME=/opt/hadoop-$HADOOP_VERSION
PIG_VERSION=0.18.0
export PIG_HOME=/opt/pig-$PIG_VERSION

echo "=== [$(date -Is)] stage: hadoop download ==="
if [ ! -x "$HADOOP_HOME/bin/hadoop" ]; then
  curl -fL --retry 3 --retry-delay 5 -o /tmp/hadoop.tgz \
    "https://archive.apache.org/dist/hadoop/common/hadoop-$HADOOP_VERSION/hadoop-$HADOOP_VERSION.tar.gz"
  tar -xzf /tmp/hadoop.tgz -C /opt
  rm -f /tmp/hadoop.tgz
fi
echo "hadoop: $("$HADOOP_HOME/bin/hadoop" version 2>/dev/null | head -1)"

echo "=== [$(date -Is)] stage: pig download ==="
if [ ! -x "$PIG_HOME/bin/pig" ]; then
  curl -fL --retry 3 --retry-delay 5 -o /tmp/pig.tgz \
    "https://archive.apache.org/dist/pig/pig-$PIG_VERSION/pig-$PIG_VERSION.tar.gz"
  tar -xzf /tmp/pig.tgz -C /opt
  rm -f /tmp/pig.tgz
fi
echo "pig: $("$PIG_HOME/bin/pig" -version 2>/dev/null | tail -1)"

echo "=== [$(date -Is)] stage: configuration ==="
CONF="$HADOOP_HOME/etc/hadoop"
mkdir -p /opt/hadoop-data/tmp /opt/hadoop-data/namenode /opt/hadoop-data/datanode \
         /opt/hadoop-data/yarn-local /opt/hadoop-data/yarn-log

grep -q '^export JAVA_HOME=' "$CONF/hadoop-env.sh" || \
  echo "export JAVA_HOME=$JAVA_HOME" >> "$CONF/hadoop-env.sh"
grep -q '^export HDFS_NAMENODE_USER=' "$CONF/hadoop-env.sh" || \
  printf 'export HDFS_NAMENODE_USER=root\nexport HDFS_DATANODE_USER=root\nexport YARN_RESOURCEMANAGER_USER=root\nexport YARN_NODEMANAGER_USER=root\n' >> "$CONF/hadoop-env.sh"

cat > "$CONF/core-site.xml" <<'XML'
<configuration>
  <property><name>fs.defaultFS</name><value>hdfs://localhost:9000</value></property>
  <property><name>hadoop.tmp.dir</name><value>/opt/hadoop-data/tmp</value></property>
</configuration>
XML

cat > "$CONF/hdfs-site.xml" <<'XML'
<configuration>
  <property><name>dfs.replication</name><value>1</value></property>
  <property><name>dfs.namenode.name.dir</name><value>file:///opt/hadoop-data/namenode</value></property>
  <property><name>dfs.datanode.data.dir</name><value>file:///opt/hadoop-data/datanode</value></property>
  <property><name>dfs.permissions.enabled</name><value>true</value></property>
</configuration>
XML

cat > "$CONF/mapred-site.xml" <<'XML'
<configuration>
  <property><name>mapreduce.framework.name</name><value>yarn</value></property>
  <property><name>mapreduce.application.classpath</name><value>{{HADOOP_MAPRED_HOME}}/share/hadoop/mapreduce/*,{{HADOOP_MAPRED_HOME}}/share/hadoop/mapreduce/lib/*</value></property>
</configuration>
XML

cat > "$CONF/yarn-site.xml" <<'XML'
<configuration>
  <property><name>yarn.nodemanager.aux-services</name><value>mapreduce_shuffle</value></property>
  <property><name>yarn.nodemanager.env-whitelist</name><value>JAVA_HOME,HADOOP_COMMON_HOME,HADOOP_HDFS_HOME,HADOOP_CONF_DIR,HADOOP_YARN_HOME,HADOOP_MAPRED_HOME</value></property>
  <property><name>yarn.nodemanager.resource.memory-mb</name><value>2048</value></property>
  <property><name>yarn.scheduler.maximum-allocation-mb</name><value>2048</value></property>
  <property><name>yarn.nodemanager.pmem-check-enabled</name><value>false</value></property>
  <property><name>yarn.nodemanager.vmem-check-enabled</name><value>false</value></property>
  <property><name>yarn.nodemanager.local-dirs</name><value>/opt/hadoop-data/yarn-local</value></property>
  <property><name>yarn.nodemanager.log-dirs</name><value>/opt/hadoop-data/yarn-log</value></property>
</configuration>
XML

echo "localhost" > "$CONF/workers"

cat > /etc/profile.d/firewatch-bigdata.sh <<PROFILE
export JAVA_HOME=$JAVA_HOME
export HADOOP_HOME=$HADOOP_HOME
export HADOOP_CONF_DIR=$HADOOP_HOME/etc/hadoop
export PIG_HOME=$PIG_HOME
export PATH=$HADOOP_HOME/bin:$HADOOP_HOME/sbin:$PIG_HOME/bin:$JAVA_HOME/bin:\$PATH
export PIG_CLASSPATH=\$($HADOOP_HOME/bin/hadoop classpath)
export FIREWATCH_HDFS_URI=hdfs://localhost:9000
export FIREWATCH_HDFS_ROOT=/firewatch
PROFILE

echo "=== [$(date -Is)] stage: format ==="
if [ ! -f /opt/hadoop-data/namenode/current/VERSION ]; then
  "$HADOOP_HOME/bin/hdfs" namenode -format -force -noninteractive
fi

echo "=== [$(date -Is)] stage: start daemons ==="
"$HADOOP_HOME/bin/hdfs" --daemon start namenode
"$HADOOP_HOME/bin/hdfs" --daemon start datanode
"$HADOOP_HOME/bin/yarn" --daemon start resourcemanager
"$HADOOP_HOME/bin/yarn" --daemon start nodemanager

for i in $(seq 1 60); do
  if "$HADOOP_HOME/bin/hdfs" dfsadmin -safemode get 2>/dev/null | grep -q 'OFF'; then break; fi
  sleep 2
done

echo "=== [$(date -Is)] stage: verify ==="
"$HADOOP_HOME/bin/hdfs" dfs -mkdir -p /firewatch
"$HADOOP_HOME/bin/hdfs" dfs -chmod 777 /firewatch
HDFS_USER=${SUDO_USER:-$(getent passwd 1000 | cut -d: -f1 || true)}
if [ -z "$HDFS_USER" ]; then
  echo "Could not determine the WSL login user for the HDFS home directory" >&2
  exit 1
fi
HDFS_GROUP=$(id -gn "$HDFS_USER")
"$HADOOP_HOME/bin/hdfs" dfs -mkdir -p /tmp "/user/$HDFS_USER"
"$HADOOP_HOME/bin/hdfs" dfs -chmod 1777 /tmp
"$HADOOP_HOME/bin/hdfs" dfs -chown "$HDFS_USER:$HDFS_GROUP" "/user/$HDFS_USER"
"$HADOOP_HOME/bin/hdfs" dfs -ls /
"$HADOOP_HOME/bin/yarn" node -list -all
echo "=== [$(date -Is)] DONE ==="
