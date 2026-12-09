FROM swr.cn-north-4.myhuaweicloud.com/ddn-k8s/docker.io/library/ubuntu:22.04

ENV DEBIAN_FRONTEND=noninteractive
RUN apt-get update -qq \
 && apt-get install -y -qq --no-install-recommends python3 python3-numpy curl procps ca-certificates \
 && rm -rf /var/lib/apt/lists/*

COPY openjdk11.tar.gz /tmp/jdk.tgz
COPY hadoop.tar.gz /tmp/hadoop.tgz
COPY spark.tgz /tmp/spark.tgz
RUN mkdir -p /opt \
 && tar xzf /tmp/jdk.tgz -C /opt \
 && tar xzf /tmp/hadoop.tgz -C /opt \
 && tar xzf /tmp/spark.tgz -C /opt \
 && rm -f /tmp/*.tgz \
 && ln -s /opt/jdk-11* /opt/java \
 && ln -s /opt/hadoop-3.3.6 /opt/hadoop \
 && ln -s /opt/spark-3.5.10-bin-hadoop3 /opt/spark

ENV JAVA_HOME=/opt/java \
    HADOOP_HOME=/opt/hadoop \
    SPARK_HOME=/opt/spark \
    HADOOP_HEAPSIZE=512 \
    PYSPARK_PYTHON=/usr/bin/python3

ENV PATH=/opt/java/bin:/opt/hadoop/bin:/opt/spark/bin:/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin

COPY entry.sh /entry.sh
RUN chmod +x /entry.sh

EXPOSE 9870 9000 8088 19888 18080 4040 7077 8080 8081
ENTRYPOINT ["/entry.sh"]
