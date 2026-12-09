"""Stage 5: 区域 PageRank —— 用行程流构建区域重要性网络"""
from pyspark.sql import functions as F
from common import spark, CLEAN, HDFS, save_json

s = spark("taxi-pagerank")
D, ITER, N = 0.85, 10, 265

edges = (s.read.parquet(CLEAN).filter("PU_Borough <> 'Unknown'")
         .groupBy("PULocationID", "DOLocationID").count()
         .filter("count > 200")
         .withColumnRenamed("PULocationID", "src").withColumnRenamed("DOLocationID", "dst")
         .cache())
print("EDGES =", edges.count())

out_w = edges.groupBy("src").agg(F.sum("count").alias("out_w"))
e = edges.join(out_w, "src").withColumn("w", F.col("count") / F.col("out_w"))
e.cache()

nodes = e.select("src").distinct().union(e.select("dst").distinct()).distinct().cache()
n_nodes = nodes.count()
# 悬挂节点（无出边）：其排名质量需按均匀分布回补，否则总质量会衰减
dangling = nodes.join(out_w, "src", "left_anti").cache()

ranks = nodes.withColumn("rank", F.lit(1.0 / n_nodes))
for i in range(ITER):
    dm = ranks.join(dangling, "src").agg(F.sum("rank")).first()[0] or 0.0
    base = (1 - D) / n_nodes + D * dm / n_nodes
    contrib = (e.alias("e").join(ranks.alias("r"), F.col("e.src") == F.col("r.src"))
               .select(F.col("e.dst").alias("dst"), (F.col("r.rank") * F.col("e.w")).alias("c")))
    agg = contrib.groupBy("dst").agg(F.sum("c").alias("s"))
    ranks = (ranks.select("src").distinct().alias("b")
             .join(agg.alias("a"), F.col("b.src") == F.col("a.dst"), "left")
             .select(F.col("b.src").alias("src"),
                     (F.lit(base) + D * F.coalesce(F.col("a.s"), F.lit(0.0))).alias("rank")))
    if i % 3 == 0:
        print("iter", i, "sum=%.4f" % ranks.agg(F.sum("rank")).first()[0])

zl = (s.read.option("header", True).option("inferSchema", True)
      .csv(f"{HDFS}/data/tlc/zones/taxi_zone_lookup.csv")
      .select(F.col("LocationID").cast("int").alias("src"), "Zone", "Borough"))
top = (ranks.join(zl, "src").orderBy(F.desc("rank")).limit(20).collect())
indeg = edges.groupBy("dst").agg(F.sum("count").alias("trips"))
save_json({
    "iterations": ITER, "damping": D, "edges": int(edges.count()),
    "top": [{"zone": r["Zone"], "borough": r["Borough"],
             "pagerank": round(float(r["rank"]) * 1000, 4)} for r in top],
}, "pagerank.json")
for r in top[:10]:
    print("%-25s %-12s %.3f" % (r["Zone"], r["Borough"], r["rank"] * 1000))
print("PAGERANK_DONE")
