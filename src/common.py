import os
from pyspark.sql import SparkSession

HDFS = ""            # 相对路径，由 Hadoop 配置 fs.defaultFS 决定
RAW = HDFS + "/data/tlc/raw"
CLEAN = HDFS + "/data/tlc/clean"
ZONE_CSV = HDFS + "/data/tlc/zones/taxi_zone_lookup.csv"
OUT = HDFS + "/data/tlc/out"
LOCAL_OUT = os.environ.get("RESULTS_DIR", os.path.expanduser("~/project/results"))


def spark(app="taxi"):
    s = (SparkSession.builder.appName(app)
         .config("spark.sql.shuffle.partitions", "24")
         .config("spark.sql.parquet.compression.codec", "snappy")
         .config("spark.sql.adaptive.enabled", "true")
         .getOrCreate())
    s.sparkContext.setLogLevel("WARN")
    return s


def save_json(obj, name):
    import json
    os.makedirs(LOCAL_OUT, exist_ok=True)
    p = os.path.join(LOCAL_OUT, name)
    with open(p, "w", encoding="utf-8") as f:
        json.dump(obj, f, ensure_ascii=False, indent=1)
    print("WROTE", p)
