#!/usr/bin/env bash
set -euo pipefail

ROOT="$(cd "$(dirname "$0")" && pwd)"
BASE="$(cd "$ROOT/.." && pwd)"

source "$ROOT/env_detect.sh"

if ! resolve_env java hadoop conf spark; then
  exit 1
fi

cd "$BASE"
if ! hdfs dfsadmin -report >/dev/null 2>&1; then hdfs --daemon start namenode; hdfs --daemon start datanode; fi
hdfs dfs -mkdir -p /rental-project/raw /rental-project/clean /rental-project/analysis
hdfs dfs -put -f "$BASE/原始数据/城中村租赁参考价格.ods" "$BASE/原始数据/小区租赁参考价格.ods" /rental-project/raw/
hdfs dfs -put -f "$BASE/02_数据/cleaned_rentals.csv" /rental-project/clean/
SPARK_LOCAL_IP=127.0.0.1 "$SPARK_HOME/bin/spark-submit" --master local[2] "$ROOT/spark_hdfs_analysis.py" > "$BASE/03_运行记录/spark-analysis.log" 2>&1
hdfs dfs -get -f /rental-project/analysis/village_by_district/part-*.csv "$BASE/02_数据/village_by_district.csv"
hdfs dfs -get -f /rental-project/analysis/community_by_district/part-*.csv "$BASE/02_数据/community_by_district.csv"

# Spark MLlib: KMeans clustering on the two district-level summary tables.
SPARK_LOCAL_IP=127.0.0.1 "$SPARK_HOME/bin/spark-submit" --master local[2] "$ROOT/spark_mllib_cluster.py" \
  > "$BASE/03_运行记录/spark-mllib-kmeans.log" 2>&1
