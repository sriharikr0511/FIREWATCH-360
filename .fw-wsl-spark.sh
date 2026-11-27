#!/usr/bin/env bash
set -euo pipefail
LOG=/opt/firewatch/spark-setup.log
exec >>"$LOG" 2>&1
echo "=== [$(date -Is)] spark install ==="

export JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64
export HADOOP_HOME=/opt/hadoop-3.5.0
export HADOOP_CONF_DIR=$HADOOP_HOME/etc/hadoop
export PATH=$HADOOP_HOME/bin:$JAVA_HOME/bin:/usr/local/bin:$PATH

if [ ! -x /opt/spark-venv/bin/python ]; then
  python3 -m venv /opt/spark-venv
fi
/opt/spark-venv/bin/pip install -q --upgrade pip
/opt/spark-venv/bin/pip install -q "pyspark==4.3.0"
SPARK_HOME=$(/opt/spark-venv/bin/python -c "import pyspark, os; print(os.path.dirname(pyspark.__file__))")
echo "SPARK_HOME=$SPARK_HOME"
ls "$SPARK_HOME/bin" | tr '\n' ' '
echo

cat > /usr/local/bin/spark-submit <<WRAPPER
#!/usr/bin/env bash
export SPARK_HOME=$SPARK_HOME
export PYSPARK_PYTHON=/usr/bin/python3
exec "$SPARK_HOME/bin/spark-submit" "\$@"
WRAPPER
chmod +x /usr/local/bin/spark-submit

if ! grep -q 'SPARK_HOME=' /etc/profile.d/firewatch-bigdata.sh; then
  cat >> /etc/profile.d/firewatch-bigdata.sh <<PROFILE
export SPARK_HOME=$SPARK_HOME
export PYSPARK_PYTHON=/usr/bin/python3
export PATH=$SPARK_HOME/bin:\$PATH
PROFILE
fi

/usr/local/bin/spark-submit --version 2>&1 | tail -4
echo "=== [$(date -Is)] SPARK DONE ==="
