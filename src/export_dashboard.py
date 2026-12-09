"""Stage 7: 汇总统计导出（供可视化大屏使用）"""
from pyspark.sql import functions as F, Window
from common import spark, CLEAN, save_json

s = spark("taxi-overview")
df = s.read.parquet(CLEAN).cache()
n = df.count()

kpi = df.agg(F.count("*").alias("trips"),
             F.round(F.sum("total_amount"), 0).alias("revenue"),
             F.round(F.avg("duration_min"), 2).alias("avg_dur"),
             F.round(F.avg("trip_distance"), 2).alias("avg_dist"),
             F.round(F.avg("speed_mph"), 2).alias("avg_speed"),
             F.min("pickup_ts").alias("t0"), F.max("pickup_ts").alias("t1")).first()

borough = (df.groupBy("PU_Borough").count().orderBy(F.desc("count")).collect())
hourly = (df.groupBy("pickup_hour").count().orderBy("pickup_hour").collect())
weekday = (df.groupBy("weekday").count().orderBy("weekday").collect())
heat = (df.groupBy("weekday", "pickup_hour").count().collect())
top_od = (df.groupBy("PU_Zone", "DO_Zone").count().orderBy(F.desc("count")).limit(22).collect())
top_pu = (df.groupBy("PULocationID", "PU_Zone", "PU_Borough").count()
          .orderBy(F.desc("count")).limit(15).collect())
pay = (df.groupBy("payment_type").count().orderBy(F.desc("count")).collect())
zone_tot = (df.groupBy("PULocationID").count().collect())
monthly = (df.groupBy("month").count().orderBy("month").collect())
dur_hist = (df.select((F.col("duration_min") / 5).cast("int").alias("b"))
            .filter("b between 0 and 35").groupBy("b").count().orderBy("b").collect())
dur_hour = (df.groupBy("pickup_hour").agg(F.round(F.avg("duration_min"), 2).alias("d"))
            .orderBy("pickup_hour").collect())

save_json({
    "kpi": {"trips": kpi["trips"], "revenue": float(kpi["revenue"] or 0),
            "avg_dur": kpi["avg_dur"], "avg_dist": kpi["avg_dist"], "avg_speed": kpi["avg_speed"],
            "t0": str(kpi["t0"]), "t1": str(kpi["t1"])},
    "borough": [{"name": r["PU_Borough"], "n": r["count"]} for r in borough],
    "hourly": [{"h": r["pickup_hour"], "n": r["count"]} for r in hourly],
    "weekday": [{"d": r["weekday"], "n": r["count"]} for r in weekday],
    "heat": [{"d": r["weekday"], "h": r["pickup_hour"], "n": r["count"]} for r in heat],
    "top_od": [{"pu": r["PU_Zone"], "do": r["DO_Zone"], "n": r["count"]} for r in top_od],
    "top_pu": [{"id": r["PULocationID"], "zone": r["PU_Zone"], "borough": r["PU_Borough"], "n": r["count"]} for r in top_pu],
    "payment": [{"type": r["payment_type"], "n": r["count"]} for r in pay],
    "zones": [{"id": r["PULocationID"], "n": r["count"]} for r in zone_tot],
    "monthly": [{"m": r["month"], "n": r["count"]} for r in monthly],
    "dur_hist": [{"b": r["b"] * 5, "n": r["count"]} for r in dur_hist],
    "avg_dur_hour": [{"h": r["pickup_hour"], "d": r["d"]} for r in dur_hour],
}, "overview.json")
print("KPI", kpi)
print("OVERVIEW_DONE")
