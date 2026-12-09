"""Stage 3: FP-Growth 挖掘「上车区域+时段 -> 下车区域」关联规则"""
from pyspark.ml.fpm import FPGrowth
from pyspark.sql import functions as F
from common import spark, CLEAN, save_json

s = spark("taxi-fpgrowth")

df = (s.read.parquet(CLEAN)
      .select("PU_Zone", "DO_Zone", "PU_Borough", "DO_Borough", "time_bucket")
      .sample(False, 0.05, seed=7)
      .filter("PU_Borough <> 'Unknown' AND DO_Borough <> 'Unknown'")
      .filter("PU_Zone NOT IN ('Unknown','NA','N/A') AND DO_Zone NOT IN ('Unknown','NA','N/A')")
      .withColumn("pu_item", F.concat(F.lit("PU:"), F.col("PU_Zone")))
      .withColumn("do_item", F.concat(F.lit("DO:"), F.col("DO_Zone")))
      .withColumn("tb_item", F.concat(F.lit("TB:"), F.col("time_bucket")))
      .select(F.array("pu_item", "do_item", "tb_item").alias("items")))
print("BASKETS =", df.count())

model = FPGrowth(itemsCol="items", minSupport=0.0008, minConfidence=0.05).fit(df)
freq = model.freqItemsets.count()
rules = (model.associationRules
         .filter(F.col("lift") > 1.2)
         .filter(F.size("antecedent") >= 1)
         .orderBy(F.desc("lift")).limit(40).collect())
print("FREQ ITEMSETS =", freq, " RULES KEPT =", len(rules))

def show(items):
    return [i.replace("PU:", "上车:").replace("DO:", "下车:").replace("TB:", "时段:") for i in items]

save_json({
    "baskets": df.count(), "freq_itemsets": freq,
    "rules": [{"antecedent": show(r["antecedent"]), "consequent": show(r["consequent"]),
               "support": round(float(r["support"]), 5),
               "confidence": round(float(r["confidence"]), 3),
               "lift": round(float(r["lift"]), 3)} for r in rules],
}, "fpgrowth.json")
for r in rules[:10]:
    print(show(r["antecedent"]), "=>", show(r["consequent"]),
          "sup=%.4f conf=%.3f lift=%.3f" % (r["support"], r["confidence"], r["lift"]))
print("FPGROWTH_DONE")
