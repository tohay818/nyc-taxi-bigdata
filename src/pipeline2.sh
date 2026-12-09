#!/bin/bash
cd /code
export RESULTS_DIR=/results
while pgrep -f "pipeline.sh|gbdt_duration|pagerank_zones|fpgrowth_od|export_dashboard" >/dev/null; do sleep 20; done
echo "=== retry kmeans START $(date)" >> /results/logs/pipeline2.log
spark-submit --master yarn --deploy-mode client --num-executors 3 --executor-memory 1g --executor-cores 1 --driver-memory 2g kmeans_zones.py > /results/logs/kmeans_zones.log 2>&1
echo "=== retry kmeans END rc=$? $(date)" >> /results/logs/pipeline2.log
spark-submit --master yarn --deploy-mode client --num-executors 3 --executor-memory 1g --executor-cores 1 --driver-memory 2g export_dashboard.py > /results/logs/export_dashboard.log 2>&1
echo "=== export END rc=$? $(date)" >> /results/logs/pipeline2.log
