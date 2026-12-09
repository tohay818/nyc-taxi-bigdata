"""WikiText-2 parquet -> HDFS 纯文本，作为 MapReduce WordCount 语料"""
from pyspark.sql import SparkSession

s = SparkSession.builder.appName("wikitext2hdfs").getOrCreate()
s.sparkContext.setLogLevel("WARN")
df = s.read.parquet("hdfs://namenode:9000/data/wordcount/wikitext.parquet")
print("ROWS", df.count(), df.columns)
df.select("text").write.mode("overwrite").text("hdfs://namenode:9000/data/wordcount/input")
print("WROTE_TEXT")
