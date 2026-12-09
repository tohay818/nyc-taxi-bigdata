"""Stage 4: GBDT 行程时长预测 + 量化评估"""
from pyspark.ml import Pipeline
from pyspark.ml.evaluation import RegressionEvaluator
from pyspark.ml.feature import StringIndexer, VectorAssembler
from pyspark.ml.regression import GBTRegressor
from pyspark.sql import functions as F
from common import spark, CLEAN, save_json

s = spark("taxi-gbdt")

df = (s.read.parquet(CLEAN)
      .select("trip_distance", "passenger_count", "pickup_hour", "weekday", "is_weekend",
              "PU_Borough", "DO_Borough", "PULocationID", "DOLocationID",
              "airport_fee", "duration_min")
      .sample(False, 0.2, seed=2023)
      .fillna({"airport_fee": 0.0, "passenger_count": 1})
      .dropna(subset=["trip_distance", "duration_min", "PULocationID", "DOLocationID",
                      "PU_Borough", "DO_Borough"]))
print("TRAIN ROWS =", df.count())

idx = [StringIndexer(inputCol=c, outputCol=c + "_i", handleInvalid="keep")
       for c in ["PU_Borough", "DO_Borough"]]
feat = VectorAssembler(inputCols=["trip_distance", "passenger_count", "pickup_hour", "weekday",
                                  "is_weekend", "PULocationID", "DOLocationID",
                                  "airport_fee", "PU_Borough_i", "DO_Borough_i"], outputCol="features")
train, test = df.randomSplit([0.8, 0.2], seed=2023)
gbt = GBTRegressor(featuresCol="features", labelCol="duration_min",
                   maxIter=40, maxDepth=5, stepSize=0.1, seed=2023)
pipe = Pipeline(stages=idx + [feat, gbt])
model = pipe.fit(train)
pred = model.transform(test).cache()

rmse = RegressionEvaluator(labelCol="duration_min", metricName="rmse").evaluate(pred)
mae = RegressionEvaluator(labelCol="duration_min", metricName="mae").evaluate(pred)
r2 = RegressionEvaluator(labelCol="duration_min", metricName="r2").evaluate(pred)
mean_d = train.agg(F.mean("duration_min")).first()[0]
base_rmse = RegressionEvaluator(labelCol="duration_min", metricName="rmse").evaluate(
    test.withColumn("prediction", F.lit(mean_d)))

imp = sorted(zip(feat.getInputCols(), model.stages[-1].featureImportances.toArray()),
             key=lambda x: -x[1])
print("RMSE=%.3f MAE=%.3f R2=%.3f BASE_RMSE=%.3f" % (rmse, mae, r2, base_rmse))
print("IMPORTANCE:", [(k, round(float(v), 3)) for k, v in imp])

# 抽样 2000 条用于可视化
scatter = (pred.select("duration_min", "prediction").sample(False, 0.01, seed=1).limit(2000).collect())
save_json({
    "rows": int(df.count()), "rmse": round(rmse, 3), "mae": round(mae, 3), "r2": round(r2, 3),
    "baseline_rmse": round(base_rmse, 3),
    "improve_pct": round((base_rmse - rmse) / base_rmse * 100, 2),
    "importance": [{"feature": k, "value": round(float(v), 4)} for k, v in imp],
    "scatter": [{"y": round(float(r["duration_min"]), 1), "p": round(float(r["prediction"]), 1)} for r in scatter],
}, "gbdt.json")
print("GBDT_DONE")
