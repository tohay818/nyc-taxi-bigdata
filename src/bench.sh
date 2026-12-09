#!/bin/bash
# 并行加速比实验：1 executor vs 3 executors
cd /code || exit 1
export RESULTS_DIR=/results

run() {
  local n=$1
  local s=$(date +%s)
  spark-submit --master yarn --deploy-mode client --num-executors "$n" \
      --executor-memory 1g --executor-cores 1 --driver-memory 1g bench.py \
      > "/results/logs/bench_e$n.log" 2>&1
  local e=$(date +%s)
  echo $((e - s))
}

t1=$(run 1)
t3=$(run 3)
sp=$(python3 -c "print(round($t1/$t3, 3))")
printf '{"executors_1_s": %s, "executors_3_s": %s, "speedup": %s}\n' "$t1" "$t3" "$sp" > /results/bench.json
cat /results/bench.json
