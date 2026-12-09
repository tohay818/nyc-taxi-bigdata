"""Stage 2: 行程时空 K-Means 热点聚类 + 轮廓系数选 k"""
from pyspark.ml.clustering import KMeans
from pyspark.ml.evaluation import ClusteringEvaluator
from pyspark.ml.feature import VectorAssembler, StandardScaler
from pyspark.sql import functions as F, Window
from common import spark, CLEAN, HDFS, save_json
import math

s = spark("taxi-kmeans")

cent = (s.read.option("header", True).option("inferSchema", True)
        .csv(f"{HDFS}/data/tlc/zones/zone_centroids.csv")
        .select(F.col("LocationID").cast("int").alias("PULocationID"),
                F.col("lon").cast("double"), F.col("lat").cast("double")))

df = (s.read.parquet(CLEAN)
      .select("PULocationID", "pickup_hour", "trip_distance")
      .join(cent, "PULocationID")
      .withColumn("h_sin", F.sin(2 * math.pi * F.col("pickup_hour") / 24))
      .withColumn("h_cos", F.cos(2 * math.pi * F.col("pickup_hour") / 24))
      .dropna())

sample = df.sample(False, 0.03, seed=42).limit(400000).cache()
print("SAMPLE =", sample.count())

asm = VectorAssembler(inputCols=["lon", "lat", "h_sin", "h_cos"], outputCol="raw")
sc = StandardScaler(inputCol="raw", outputCol="features", withMean=True, withStd=True)
asm_df = asm.transform(sample)
scaler = sc.fit(asm_df)
prep = scaler.transform(asm_df).cache()

ev = ClusteringEvaluator(featuresCol="features", metricName="silhouette", distanceMeasure="squaredEuclidean")
rows, best = [], None
for k in [4, 6, 8, 10, 12, 15]:
    m = KMeans(k=k, seed=42, maxIter=50, tol=1e-4).fit(prep)
    sil = ev.evaluate(m.transform(prep))
    wssse = m.summary.trainingCost
    rows.append({"k": k, "silhouette": round(sil, 4), "wssse": round(wssse, 1)})
    print("k=%d silhouette=%.4f wssse=%.1f" % (k, sil, wssse))
    if best is None or sil > best[1]:
        best = (k, sil, m)
k, sil, model = best
print("BEST k =", k)

allprep = scaler.transform(asm.transform(df.sample(False, 0.2, seed=11))).cache()
pred = model.transform(allprep).select("PULocationID", "pickup_hour", "prediction")
# 统计用，不回写 HDFS

centers = model.clusterCenters()
by_cluster = (pred.groupBy("prediction").count().orderBy("prediction").collect())
by_hour = (pred.groupBy("prediction", "pickup_hour").count().orderBy("prediction", "pickup_hour").collect())

# 反标准化中心点，便于地图展示
mean, std = scaler.mean.toArray(), scaler.std.toArray()
real = [[round(float(c[i] * std[i] + mean[i]), 5) for i in range(4)] for c in centers]

# 每个簇的 Top 区域
zl = (s.read.option("header", True).option("inferSchema", True)
      .csv(f"{HDFS}/data/tlc/zones/taxi_zone_lookup.csv")
      .select(F.col("LocationID").cast("int").alias("PULocationID"), "Zone", "Borough"))
det = pred.join(zl, "PULocationID")
topz = (det.groupBy("prediction", "Zone", "Borough").count()
        .withColumn("rn", F.row_number().over(
            Window.partitionBy("prediction").orderBy(F.desc("count"))))
        .filter("rn<=5").orderBy("prediction", "rn").collect())

save_json({
    "best_k": k, "silhouette": round(sil, 4),
    "k_scan": rows,
    "clusters": [{"id": int(r["prediction"]), "n": r["count"],
                  "lon": real[i][0], "lat": real[i][1]} for i, r in enumerate(by_cluster)],
    "hour_profile": [{"cluster": int(r["prediction"]), "hour": int(r["pickup_hour"]), "n": r["count"]} for r in by_hour],
    "top_zones": [{"cluster": int(r["prediction"]), "zone": r["Zone"], "borough": r["Borough"], "n": r["count"]} for r in topz],
}, "kmeans.json")
print("KMEANS_DONE")
