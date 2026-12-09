"""Stage 1: ETL 数据清洗与特征工程 (Spark SQL)"""
from pyspark.sql import functions as F
from common import spark, RAW, CLEAN, ZONE_CSV

s = spark("taxi-etl")

# 各月 parquet 的整数位宽不一致（INT32/INT64），逐文件读取后按统一 schema 转换再 union
CANON = {"VendorID": "int", "tpep_pickup_datetime": "timestamp", "tpep_dropoff_datetime": "timestamp",
         "passenger_count": "int", "trip_distance": "double", "RatecodeID": "int",
         "store_and_fwd_flag": "string", "PULocationID": "int", "DOLocationID": "int",
         "payment_type": "int", "fare_amount": "double", "extra": "double", "mta_tax": "double",
         "tip_amount": "double", "tolls_amount": "double", "improvement_surcharge": "double",
         "total_amount": "double", "congestion_surcharge": "double", "airport_fee": "double"}

raw = None
for m in range(1, 13):
    p = f"{RAW}/yellow_tripdata_2023-{m:02d}.parquet"
    d = s.read.parquet(p)
    for c in CANON:
        if c not in d.columns:
            d = d.withColumn(c, F.lit(None))
    d = d.select([F.col(c).cast(t).alias(c) for c, t in CANON.items()])
    raw = d if raw is None else raw.unionByName(d)
raw = raw.cache()
print("RAW COUNT =", raw.count())
print("MONTHS =", [r[0] for r in raw.select(F.date_format("tpep_pickup_datetime", "yyyy-MM").alias("m"))
                  .distinct().orderBy("m").collect()])

zones = (s.read.option("header", True).option("inferSchema", True).csv(ZONE_CSV)
         .select(F.col("LocationID").cast("int").alias("LocationID"),
                 F.trim("Borough").alias("Borough"), F.trim("Zone").alias("Zone"),
                 F.trim("service_zone").alias("service_zone")))

df = (raw.select(
        "VendorID", "tpep_pickup_datetime", "tpep_dropoff_datetime",
        "passenger_count", "trip_distance", "PULocationID", "DOLocationID",
        "payment_type", "fare_amount", "tip_amount", "total_amount", "airport_fee")
      .withColumn("pickup_ts", F.to_timestamp("tpep_pickup_datetime"))
      .withColumn("dropoff_ts", F.to_timestamp("tpep_dropoff_datetime"))
      .withColumn("duration_min",
                  (F.unix_timestamp("dropoff_ts") - F.unix_timestamp("pickup_ts")) / 60.0)
      .withColumn("speed_mph", F.col("trip_distance") / (F.col("duration_min") / 60.0))
      .withColumn("pickup_hour", F.hour("pickup_ts"))
      .withColumn("weekday", ((F.dayofweek("pickup_ts") + 5) % 7))          # 0=Mon
      .withColumn("is_weekend", F.when(F.col("weekday") >= 5, 1).otherwise(0))
      .withColumn("month", F.date_format("pickup_ts", "yyyy-MM"))
      .withColumn("time_bucket", F.when(F.col("pickup_hour").between(6, 9), "morning_peak")
                   .when(F.col("pickup_hour").between(10, 16), "daytime")
                   .when(F.col("pickup_hour").between(17, 20), "evening_peak")
                   .otherwise("night"))
      .filter(F.col("pickup_ts").between("2023-01-01", "2024-01-01 00:00:00"))
      .filter(F.col("duration_min").between(1, 180))
      .filter(F.col("trip_distance").between(0.1, 100))
      .filter(F.col("speed_mph").between(0, 80))
      .filter(F.col("fare_amount").between(0, 500))
      .filter(F.col("passenger_count").between(0, 6))
      .filter(F.col("PULocationID").between(1, 265))
      .filter(F.col("DOLocationID").between(1, 265)))

pu = zones.select(F.col("LocationID").alias("PULocationID"),
                  F.col("Borough").alias("PU_Borough"), F.col("Zone").alias("PU_Zone"))
do = zones.select(F.col("LocationID").alias("DOLocationID"),
                  F.col("Borough").alias("DO_Borough"), F.col("Zone").alias("DO_Zone"))

clean = (df.join(pu, "PULocationID", "left").join(do, "DOLocationID", "left")
           .fillna({"PU_Borough": "Unknown", "DO_Borough": "Unknown",
                    "PU_Zone": "Unknown", "DO_Zone": "Unknown"})
           .drop("tpep_pickup_datetime", "tpep_dropoff_datetime"))

clean.write.mode("overwrite").partitionBy("month").parquet(CLEAN)

n = s.read.parquet(CLEAN).count()
print("CLEAN COUNT =", n)
print("CLEAN RATE = %.4f" % (n / raw.count()))
s.read.parquet(CLEAN).select("duration_min", "trip_distance", "speed_mph",
                             "fare_amount", "total_amount").summary(
    "count", "mean", "stddev", "min", "25%", "50%", "75%", "max").show(truncate=False)
