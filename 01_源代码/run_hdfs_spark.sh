#!/usr/bin/env bash
set -euo pipefail

ROOT="$(cd "$(dirname "$0")" && pwd)"
BASE="$(cd "$ROOT/.." && pwd)"

source "$ROOT/env_detect.sh"

if ! resolve_env java hadoop conf spark; then
  exit 1
fi
export HADOOP_CONF_DIR

cd "$BASE"

if ! hdfs dfsadmin -report >/dev/null 2>&1; then
  hdfs --daemon start namenode
  hdfs --daemon start datanode
fi

# Bounded wait until HDFS exits safemode and accepts commands.
HDFS_READY=0
for i in $(seq 1 30); do
  if hdfs dfsadmin -safemode get 2>/dev/null | grep -q "Safe mode is OFF"; then
    if hdfs dfs -ls / >/dev/null 2>&1; then
      HDFS_READY=1
      break
    fi
  fi
  sleep 1
done

if [[ "$HDFS_READY" -ne 1 ]]; then
  echo "[ERROR] HDFS did not become ready (safemode OFF) within 30s." >&2
  exit 1
fi

hdfs dfs -mkdir -p /rental-project/raw /rental-project/clean /rental-project/analysis
hdfs dfs -put -f "$BASE/原始数据/城中村租赁参考价格.ods" "$BASE/原始数据/小区租赁参考价格.ods" /rental-project/raw/
hdfs dfs -put -f "$BASE/02_数据/cleaned_rentals.csv" /rental-project/clean/

# Step 1: Spark SQL district- and street-level aggregations (HDFS -> HDFS).
SPARK_LOCAL_IP=127.0.0.1 "$SPARK_HOME/bin/spark-submit" --master local[2] "$ROOT/spark_hdfs_analysis.py" \
  > "$BASE/03_运行记录/spark-analysis.log" 2>&1

# Step 2: Spark MLlib KMeans clustering & k-evaluation (HDFS -> HDFS).
SPARK_LOCAL_IP=127.0.0.1 "$SPARK_HOME/bin/spark-submit" --master local[2] "$ROOT/spark_mllib_cluster.py" \
  > "$BASE/03_运行记录/spark-mllib-kmeans.log" 2>&1

# Step 2b: Spark MLlib supervised rent regression & valuation (HDFS -> HDFS).
SPARK_LOCAL_IP=127.0.0.1 "$SPARK_HOME/bin/spark-submit" --master local[2] "$ROOT/spark_mllib_regression.py" \
  > "$BASE/03_运行记录/spark-mllib-regression.log" 2>&1

# Step 3: Export all 10 analysis CSVs from HDFS to 02_数据/.
for name in \
  village_by_district \
  community_by_district \
  village_by_street \
  community_by_street \
  district_kmeans \
  kmeans_k_eval \
  street_kmeans \
  regression_model_eval \
  rent_prediction_grid \
  community_valuation; do
  hdfs dfs -get -f "/rental-project/analysis/${name}/part-*.csv" "$BASE/02_数据/${name}.csv"
done

# Step 4: Generate reproducible charts if matplotlib is available.
PLOT_PY="${PYTHON_BIN:-python3}"
if command -v "$PLOT_PY" >/dev/null 2>&1 && "$PLOT_PY" -c "import matplotlib" >/dev/null 2>&1; then
  "$PLOT_PY" "$ROOT/plot_spark_results.py"
else
  echo "[INFO] matplotlib 不可用，跳过自动绘图（可用含 matplotlib 的 Python 运行 01_源代码/plot_spark_results.py）。"
fi
