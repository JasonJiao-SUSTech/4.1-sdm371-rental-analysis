#!/usr/bin/env bash
set -euo pipefail

ROOT="$(cd "$(dirname "$0")" && pwd)"
BASE="$(cd "$ROOT/.." && pwd)"

source "$ROOT/env_detect.sh"
cd "$BASE"

echo "=== [1/4] 只读环境检查 ==="
bash "$ROOT/check_env.sh"

echo
echo "=== [2/4] Kafka 启动、消息回放与数据清洗 ==="
bash "$ROOT/run_kafka_pipeline.sh"

echo
echo "=== [3/4] HDFS 上传、Spark SQL / MLlib 全流程与绘图 ==="
bash "$ROOT/run_hdfs_spark.sh"

echo
echo "=== [4/4] HDFS 全量 6360 条副本 CRUD 验证 ==="
mkdir -p "$BASE/03_运行记录"
bash "$ROOT/hdfs_crud_demo.sh" | tee "$BASE/03_运行记录/hdfs-crud.log"

resolve_env python >/dev/null 2>&1 || PYTHON_BIN="python3"
echo
echo "=== 全流程执行完成 ==="
echo "启动交互可视化平台："
echo "  $PYTHON_BIN 01_源代码/visualization_dashboard.py"
