#!/bin/bash
# 依次执行后续分析任务（等待 ETL 完成）
cd /code
export RESULTS_DIR=/results
mkdir -p /results/logs
while pgrep -f "etl.py" >/dev/null; do sleep 20; done
echo "=== ETL finished, pipeline start $(date)" >> /results/logs/pipeline.log
for job in kmeans_zones fpgrowth_od gbdt_duration pagerank_zones export_dashboard; do
  echo "=== $job START $(date)" >> /results/logs/pipeline.log
  spark-submit --master yarn --deploy-mode client \
      --num-executors 3 --executor-memory 1g --executor-cores 1 --driver-memory 2g \
      $job.py > /results/logs/$job.log 2>&1
  echo "=== $job END rc=$? $(date)" >> /results/logs/pipeline.log
done
echo "=== ALL DONE $(date)" >> /results/logs/pipeline.log
