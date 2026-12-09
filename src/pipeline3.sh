#!/bin/bash
cd /code
export RESULTS_DIR=/results
while pgrep -f "kmeans_zones" >/dev/null; do sleep 20; done
for job in fpgrowth_od gbdt_duration export_dashboard; do
  echo "=== $job START $(date)" >> /results/logs/pipeline3.log
  spark-submit --master yarn --deploy-mode client \
      --num-executors 3 --executor-memory 1g --executor-cores 1 --driver-memory 2g \
      $job.py > /results/logs/$job.log 2>&1
  echo "=== $job END rc=$? $(date)" >> /results/logs/pipeline3.log
done
echo "=== PIPELINE3 DONE $(date)" >> /results/logs/pipeline3.log
