#!/usr/bin/env bash
set -euo pipefail
LOG=/opt/firewatch/services.log
exec >>"$LOG" 2>&1
echo "=== [$(date -Is)] installing systemd units ==="

HADOOP_HOME=/opt/hadoop-3.5.0
JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64

unit() {
  name=$1; description=$2; exec_line=$3
  cat > "/etc/systemd/system/$name.service" <<UNIT
[Unit]
Description=$description
After=network.target

[Service]
Type=simple
User=root
Environment=JAVA_HOME=$JAVA_HOME
Environment=HADOOP_HOME=$HADOOP_HOME
Environment=HADOOP_CONF_DIR=$HADOOP_HOME/etc/hadoop
Environment=HDFS_NAMENODE_USER=root
Environment=HDFS_DATANODE_USER=root
Environment=YARN_RESOURCEMANAGER_USER=root
Environment=YARN_NODEMANAGER_USER=root
ExecStart=$exec_line
Restart=on-failure
RestartSec=5

[Install]
WantedBy=multi-user.target
UNIT
}

unit firewatch-hdfs-namenode "FIREWATCH HDFS NameNode" "$HADOOP_HOME/bin/hdfs namenode"
unit firewatch-hdfs-datanode "FIREWATCH HDFS DataNode" "$HADOOP_HOME/bin/hdfs datanode"
unit firewatch-yarn-resourcemanager "FIREWATCH YARN ResourceManager" "$HADOOP_HOME/bin/yarn resourcemanager"
unit firewatch-yarn-nodemanager "FIREWATCH YARN NodeManager" "$HADOOP_HOME/bin/yarn nodemanager"

# The setup script starts the daemons by hand. Stop those copies first, or the
# services cannot bind their ports.
export JAVA_HOME HADOOP_HOME
for daemon in "yarn nodemanager" "yarn resourcemanager" "hdfs datanode" "hdfs namenode"; do
  set -- $daemon
  "$HADOOP_HOME/bin/$1" --daemon stop "$2" || true
done

systemctl daemon-reload
systemctl enable --now firewatch-hdfs-namenode firewatch-hdfs-datanode \
                       firewatch-yarn-resourcemanager firewatch-yarn-nodemanager

for i in $(seq 1 40); do
  if "$HADOOP_HOME/bin/hdfs" dfsadmin -safemode get 2>/dev/null | grep -q 'OFF'; then break; fi
  sleep 3
done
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
echo "--- systemctl ---"
systemctl --no-pager --lines=0 status firewatch-hdfs-namenode firewatch-hdfs-datanode firewatch-yarn-resourcemanager firewatch-yarn-nodemanager || true
echo "--- hdfs / ---"
"$HADOOP_HOME/bin/hdfs" dfs -ls /
echo "--- yarn nodes ---"
"$HADOOP_HOME/bin/yarn" node -list -all
echo "=== [$(date -Is)] SERVICES DONE ==="
