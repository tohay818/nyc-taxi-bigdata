#!/bin/bash
# 3 节点 Hadoop + Spark 集群节点启动脚本（角色由 ROLE 环境变量决定）
set -e
ROLE=${ROLE:-worker}
export JAVA_HOME=/opt/java
export HADOOP_HOME=/opt/hadoop
export SPARK_HOME=/opt/spark
export HADOOP_CONF_DIR=$HADOOP_HOME/etc/hadoop
export YARN_CONF_DIR=$HADOOP_CONF_DIR
export PATH=$JAVA_HOME/bin:$HADOOP_HOME/bin:$HADOOP_HOME/sbin:$SPARK_HOME/bin:$PATH
export HADOOP_HEAPSIZE=512
export YARN_HEAPSIZE=512

mkdir -p /data/hdfs/name /data/hdfs/data /data/tmp /data/logs

cat > $HADOOP_CONF_DIR/core-site.xml <<'EOF'
<?xml version="1.0"?>
<configuration>
  <property><name>fs.defaultFS</name><value>hdfs://namenode:9000</value></property>
  <property><name>hadoop.tmp.dir</name><value>/data/tmp</value></property>
  <property><name>io.file.buffer.size</name><value>131072</value></property>
</configuration>
EOF

cat > $HADOOP_CONF_DIR/hdfs-site.xml <<'EOF'
<?xml version="1.0"?>
<configuration>
  <property><name>dfs.replication</name><value>3</value></property>
  <property><name>dfs.namenode.name.dir</name><value>file:///data/hdfs/name</value></property>
  <property><name>dfs.datanode.data.dir</name><value>file:///data/hdfs/data</value></property>
  <property><name>dfs.namenode.http-address</name><value>0.0.0.0:9870</value></property>
  <property><name>dfs.permissions.enabled</name><value>false</value></property>
  <property><name>dfs.blocksize</name><value>134217728</value></property>
</configuration>
EOF

cat > $HADOOP_CONF_DIR/yarn-site.xml <<'EOF'
<?xml version="1.0"?>
<configuration>
  <property><name>yarn.resourcemanager.hostname</name><value>namenode</value></property>
  <property><name>yarn.nodemanager.aux-services</name><value>mapreduce_shuffle</value></property>
  <property><name>yarn.nodemanager.env-whitelist</name><value>JAVA_HOME,HADOOP_COMMON_HOME,HADOOP_HDFS_HOME,HADOOP_CONF_DIR,CLASSPATH_PREPEND_DISTCACHE,HADOOP_YARN_HOME,HADOOP_MAPRED_HOME</value></property>
  <property><name>yarn.nodemanager.resource.memory-mb</name><value>2048</value></property>
  <property><name>yarn.nodemanager.resource.cpu-vcores</name><value>2</value></property>
  <property><name>yarn.scheduler.maximum-allocation-mb</name><value>2048</value></property>
  <property><name>yarn.nodemanager.vmem-check-enabled</name><value>false</value></property>
  <property><name>yarn.nodemanager.pmem-check-enabled</name><value>false</value></property>
  <property><name>yarn.resourcemanager.webapp.address</name><value>0.0.0.0:8088</value></property>
  <property><name>yarn.log-aggregation-enable</name><value>true</value></property>
  <property><name>yarn.resourcemanager.address</name><value>namenode:8032</value></property>
</configuration>
EOF

cat > $HADOOP_CONF_DIR/mapred-site.xml <<'EOF'
<?xml version="1.0"?>
<configuration>
  <property><name>mapreduce.framework.name</name><value>yarn</value></property>
  <property><name>yarn.app.mapreduce.am.env</name><value>HADOOP_MAPRED_HOME=/opt/hadoop</value></property>
  <property><name>mapreduce.map.env</name><value>HADOOP_MAPRED_HOME=/opt/hadoop</value></property>
  <property><name>mapreduce.reduce.env</name><value>HADOOP_MAPRED_HOME=/opt/hadoop</value></property>
  <property><name>mapreduce.map.memory.mb</name><value>1024</value></property>
  <property><name>mapreduce.reduce.memory.mb</name><value>1024</value></property>
  <property><name>mapreduce.map.java.opts</name><value>-Xmx800m</value></property>
  <property><name>mapreduce.reduce.java.opts</name><value>-Xmx800m</value></property>
  <property><name>mapreduce.jobhistory.address</name><value>namenode:10020</value></property>
  <property><name>mapreduce.jobhistory.webapp.address</name><value>0.0.0.0:19888</value></property>
</configuration>
EOF

sed -i '/^# export JAVA_HOME/c\export JAVA_HOME=/opt/java' $HADOOP_CONF_DIR/hadoop-env.sh
sed -i '/^export JAVA_HOME=/c\export JAVA_HOME=/opt/java' $HADOOP_CONF_DIR/hadoop-env.sh
echo "namenode" > $HADOOP_CONF_DIR/workers

cat > $SPARK_HOME/conf/spark-defaults.conf <<'EOF'
spark.master                     yarn
spark.eventLog.enabled           true
spark.eventLog.dir               hdfs://namenode:9000/spark-history
spark.history.fs.logDirectory    hdfs://namenode:9000/spark-history
spark.history.ui.port            18080
spark.driver.memory              1g
spark.executor.memory            1g
spark.executor.cores             1
spark.dynamicAllocation.enabled  false
spark.serializer                 org.apache.spark.serializer.KryoSerializer
spark.sql.shuffle.partitions     24
spark.sql.adaptive.enabled       true
EOF

cat > $SPARK_HOME/conf/spark-env.sh <<'EOF'
export JAVA_HOME=/opt/java
export HADOOP_CONF_DIR=/opt/hadoop/etc/hadoop
export YARN_CONF_DIR=/opt/hadoop/etc/hadoop
export PYSPARK_PYTHON=/usr/bin/python3
EOF

echo "=================== 节点 $ROLE / $(hostname) 启动 ==================="
if [ "$ROLE" = "master" ]; then
  if [ ! -f /data/hdfs/name/current/VERSION ]; then
    echo ">>> 首次启动，格式化 NameNode"
    hdfs namenode -format -force -nonInteractive >/data/logs/format.log 2>&1
  fi
  hdfs --daemon start namenode
  for i in $(seq 1 30); do hdfs dfsadmin -safemode get >/dev/null 2>&1 && break; sleep 2; done
  hdfs dfs -mkdir -p /spark-history /data/tlc/raw /data/tlc/zones /data/wordcount 2>/dev/null || true
  yarn --daemon start resourcemanager
  hdfs --daemon start datanode
  yarn --daemon start nodemanager
  sleep 10
  mapred --daemon start historyserver || true
  $SPARK_HOME/sbin/start-history-server.sh || true
else
  sleep 12
  hdfs --daemon start datanode
  yarn --daemon start nodemanager
fi
sleep 5
echo ">>> 进程列表"; jps
echo ">>> 启动完成 $(date)"
tail -f /dev/null
