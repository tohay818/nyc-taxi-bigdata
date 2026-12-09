"""Stage 6: Spark Structured Streaming 实时热点检测（HDFS 落地目录 + 15 分钟窗口）"""
import subprocess, time, threading
from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, TimestampType, IntegerType, StringType
from common import spark, CLEAN

LAND = "hdfs://namenode:9000/data/tlc/stream"
BATCH = "hdfs://namenode:9000/data/tlc/stream_batch"


def sh(cmd):
    return subprocess.run(cmd, shell=True, capture_output=True, text=True).stdout


s = spark("taxi-streaming")
sh("hdfs dfs -rm -r -f /data/tlc/stream /data/tlc/stream_batch")
sh("hdfs dfs -mkdir -p /data/tlc/stream")

sample = (s.read.parquet(CLEAN).filter("month = '2023-06'")
          .select("pickup_ts", "PULocationID", "PU_Zone").limit(60000))
n = sample.count()
print("SAMPLE ROWS =", n, flush=True)

sample.repartition(6).write.mode("overwrite").parquet(BATCH)
files = [l.split()[-1] for l in sh("hdfs dfs -ls /data/tlc/stream_batch").splitlines() if "part-" in l]
print("BATCH FILES =", len(files), flush=True)

schema = StructType([StructField("pickup_ts", TimestampType()),
                     StructField("PULocationID", IntegerType()),
                     StructField("PU_Zone", StringType())])

q = (s.readStream.schema(schema).parquet(LAND)
     .withWatermark("pickup_ts", "5 minutes")
     .groupBy(F.window("pickup_ts", "15 minutes"), "PU_Zone")
     .count()
     .writeStream.format("console").outputMode("update")
     .option("truncate", "false").option("numRows", "8")
     .trigger(processingTime="5 seconds").start())


def feed():
    for i, f in enumerate(files):
        time.sleep(6)
        sh(f"hdfs dfs -cp {f} /data/tlc/stream/batch-{i:02d}.parquet")
        print(">>> 注入微批", i + 1, flush=True)


threading.Thread(target=feed, daemon=True).start()
time.sleep(55)
q.stop()
print("STREAMING_DONE", q.status, flush=True)
