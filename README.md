# NYC Taxi Spatio-Temporal Mining (Hadoop + Spark)

A distributed big-data course project: hotspot mining and trip-duration prediction on 36 million NYC taxi trips, built on a 3-node Hadoop + Spark cluster.

Team: Haoyu Tong, Xingyuan Xiao, Junjie Zhu

![Dashboard](docs/dashboard.png)

## Repository layout

| Path | Description |
|---|---|
| `src/common.py` | Shared config: HDFS paths, SparkSession, result output |
| `src/etl.py` | Data cleaning (out-of-range timestamps, abnormal duration / speed / fare) and monthly-partitioned write back to HDFS |
| `src/kmeans_zones.py` | Spatio-temporal K-Means hotspot clustering (lat/lon + sin/cos hour encoding, k chosen by silhouette) |
| `src/fpgrowth_od.py` | FP-Growth association rules over pickup zone / dropoff zone / time slot |
| `src/gbdt_duration.py` | GBDT trip-duration regression (RMSE / MAE / R²) |
| `src/pagerank_zones.py` | Zone PageRank implemented with DataFrame message passing |
| `src/streaming_hotspot.py` | Structured Streaming real-time hotspot detection (15-minute windows) |
| `src/bench.py`, `bench.sh` | Parallelism benchmark (1 vs 3 executors) |
| `src/make_zones.py`, `build_data.py`, `export_dashboard.py` | Zone centroids and dashboard data generation |
| `src/wikitext2hdfs.py` | Uploads the WordCount test corpus |
| `src/pipeline*.sh` | Runs all analysis jobs in order |
| `deploy/` | `Dockerfile`, `entry.sh`, `docker-compose.yml` for the 3-node Hadoop + Spark cluster |
| `dashboard/` | Offline ECharts dashboard; open `index.html` directly in a browser |
| `download_data.ps1` | Downloads the dataset (~612 MB) |
| `download_deps.ps1` | Downloads Hadoop 3.3.6 / Spark 3.5.10 / OpenJDK 11 packages into `deploy/` |

## Environment

| Component | Version |
|---|---|
| Hadoop | 3.3.6 (HDFS + YARN + MapReduce) |
| Spark | 3.5.10 (pre-built for Hadoop 3) |
| JDK | OpenJDK 11 |
| Python | 3.10 (PySpark) |
| Docker | 20+ with docker compose |
| Hardware | ≥ 8 cores / 16 GB RAM recommended (we used a single 24-core / 32 GB host running 3 containers) |

## Dataset

- Source: NYC TLC Trip Record Data (Yellow Taxi), all 12 months of 2023 in Parquet — 38,310,226 trips, ~606 MB — plus the zone lookup table `taxi_zone_lookup.csv` and zone shapes `taxi_zones.zip`.
- Official page: https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page
- Download: on Windows run `download_data.ps1` (saves to `%USERPROFILE%\Downloads\bigdata`). On Linux, use curl with `https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_2023-MM.parquet` (MM = 01–12).
- The raw data is public and large, so it is not stored in this repository.

## Getting started

### 1. View the results only
Open `dashboard/index.html` in a browser.

### 2. Build the 3-node cluster
```powershell
powershell -ExecutionPolicy Bypass -File download_deps.ps1   # packages go to deploy/
cd deploy
docker build -t bd-node:1.0 .
docker compose up -d
docker exec namenode hdfs dfsadmin -report   # should list 3 live DataNodes
```
Web UIs: HDFS http://localhost:9870 · YARN http://localhost:8088 · Spark History http://localhost:18080

### 3. Load the data into HDFS
```bash
hdfs dfs -mkdir -p /data/tlc/raw /data/tlc/zones
hdfs dfs -put yellow_tripdata_2023-*.parquet /data/tlc/raw/
hdfs dfs -put taxi_zone_lookup.csv zone_centroids.csv /data/tlc/zones/
```

### 4. Run the analysis
```bash
cd src
export RESULTS_DIR=../results
spark-submit --master yarn etl.py
spark-submit --master yarn kmeans_zones.py
spark-submit --master yarn fpgrowth_od.py
spark-submit --master yarn gbdt_duration.py
spark-submit --master yarn pagerank_zones.py
spark-submit --master yarn streaming_hotspot.py
python build_data.py          # generates dashboard/data.js
```
Or run `bash pipeline.sh`; logs are written to `$RESULTS_DIR/logs/`.

`build_data.py` reads these environment variables: `RESULTS_DIR` (result JSON directory), `DASH_DIR` (dashboard directory), `ZONE_DIR` (zone lookup directory).

### 5. WordCount smoke test
```bash
hadoop jar $HADOOP_HOME/share/hadoop/mapreduce/hadoop-mapreduce-examples-3.3.6.jar wordcount \
  -D mapreduce.job.reduces=2 /data/wordcount /out/wordcount
```

## Key results

| Task | Result |
|---|---|
| Data cleaning | 38.31M → 36.01M trips (93.99% kept) |
| K-Means | best k = 4, silhouette 0.528 |
| FP-Growth | 885 frequent itemsets, 40 rules, top lift 9.80 |
| GBDT | RMSE 4.75 min, MAE 3.01 min, R² 0.812 (RMSE −56.6% vs. mean baseline) |
| PageRank | 265 zones, 5,620 OD edges; Upper East Side North ranks first |

## License
Code is released under the MIT License. The dataset belongs to NYC TLC and is used under its open-data terms.
