"""并行加速比基准：高基数分组聚合（真实 Shuffle 负载）"""
from pyspark.sql import functions as F
from common import spark, CLEAN

s = spark("taxi-bench")
df = s.read.parquet(CLEAN).select("PULocationID", "DOLocationID", "pickup_hour", "weekday",
                                  "trip_distance", "total_amount")
agg = (df.groupBy("PULocationID", "DOLocationID", "pickup_hour", "weekday")
       .agg(F.count("*").alias("trips"),
            F.round(F.avg("trip_distance"), 2).alias("avg_dist"),
            F.round(F.sum("total_amount"), 1).alias("fare")))
agg.write.mode("overwrite").parquet("hdfs://namenode:9000/data/tlc/out/bench")
print("BENCH ROWS =", s.read.parquet("hdfs://namenode:9000/data/tlc/out/bench").count())
