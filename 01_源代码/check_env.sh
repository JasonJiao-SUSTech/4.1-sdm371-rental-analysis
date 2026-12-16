#!/usr/bin/env bash
# 只读环境检查：不启动服务、不安装依赖、不写入项目目录。
set -u

ROOT="$(cd "$(dirname "$0")" && pwd)"
BASE="$(cd "$ROOT/.." && pwd)"

source "$ROOT/env_detect.sh"

echo "=== 只读环境检查 ==="
echo "脚本目录: $ROOT"
echo "项目根目录: $BASE"
echo

ENV_TRACE=1
if resolve_env; then
  ENV_OK=1
else
  ENV_OK=0
fi

CORE_MISSING=0
if [[ "$ENV_OK" -ne 1 ]]; then
  CORE_MISSING=1
fi

echo "--- 最终解析结果 ---"
echo "JAVA_HOME=${JAVA_HOME:-<unset>}"
echo "KAFKA_HOME=${KAFKA_HOME:-<unset>}"
echo "HADOOP_HOME=${HADOOP_HOME:-<unset>}"
echo "HADOOP_CONF_DIR=${HADOOP_CONF_DIR:-<unset>}"
echo "SPARK_HOME=${SPARK_HOME:-<unset>}"
echo "PYTHON_BIN=${PYTHON_BIN:-<unset>}"
echo

echo "--- 核心工具 ---"
PYTHON_FOUND=0
if [[ -n "${PYTHON_BIN:-}" && -x "${PYTHON_BIN:-}" ]] && "$PYTHON_BIN" -c 'import kafka, odf' >/dev/null 2>&1; then
  PYTHON_FOUND=1
  PYTHON_VERSION="$("$PYTHON_BIN" --version 2>&1 | head -n 1)"
  echo "[OK] Python: $PYTHON_VERSION ($PYTHON_BIN)"
else
  echo "[MISSING] Python: ${PYTHON_BIN:-<unset>}（需要可执行且能导入 kafka, odf）"
  CORE_MISSING=1
fi

if [[ -n "${JAVA_HOME:-}" && -x "$JAVA_HOME/bin/java" ]]; then
  echo "[OK] Java: $("$JAVA_HOME/bin/java" -version 2>&1 | head -n 1) ($JAVA_HOME/bin/java)"
else
  echo "[MISSING] Java: ${JAVA_HOME:-<unset>}/bin/java"
  CORE_MISSING=1
fi

if [[ -n "${HADOOP_HOME:-}" && -x "$HADOOP_HOME/bin/hdfs" ]]; then
  echo "[OK] Hadoop: $("$HADOOP_HOME/bin/hdfs" version 2>&1 | head -n 1) ($HADOOP_HOME/bin/hdfs)"
else
  echo "[MISSING] Hadoop: ${HADOOP_HOME:-<unset>}/bin/hdfs"
  CORE_MISSING=1
fi

if [[ -n "${SPARK_HOME:-}" && -x "$SPARK_HOME/bin/spark-submit" ]]; then
  SPARK_VERSION="$("$SPARK_HOME/bin/spark-submit" --version 2>&1 | sed -n 's/.*version \([0-9][0-9.]*\).*/\1/p' | head -n 1)"
  echo "[OK] Spark: ${SPARK_VERSION:-<未取到版本行>} ($SPARK_HOME/bin/spark-submit)"
else
  echo "[MISSING] Spark: ${SPARK_HOME:-<unset>}/bin/spark-submit"
  CORE_MISSING=1
fi

if [[ -n "${KAFKA_HOME:-}" && -x "$KAFKA_HOME/bin/kafka-topics.sh" ]]; then
  echo "[OK] Kafka: $("$KAFKA_HOME/bin/kafka-topics.sh" --version 2>&1 | head -n 1) ($KAFKA_HOME/bin/kafka-topics.sh)"
else
  echo "[MISSING] Kafka: ${KAFKA_HOME:-<unset>}/bin/kafka-topics.sh"
  CORE_MISSING=1
fi
echo

echo "--- 必要文件 ---"
check_file() {
  local label="$1"
  local path="$2"
  if [[ -f "$path" ]]; then
    echo "[OK] $label: $path"
  else
    echo "[MISSING] $label: $path"
    CORE_MISSING=1
  fi
}
check_file "城中村源数据" "$BASE/原始数据/城中村租赁参考价格.ods"
check_file "小区源数据" "$BASE/原始数据/小区租赁参考价格.ods"
check_file "清洗数据" "$BASE/02_数据/cleaned_rentals.csv"
check_file "Kafka 配置" "$BASE/06_配置/kafka-server.properties"
check_file "Kafka cluster id" "$BASE/06_配置/kafka-cluster-id.txt"
echo

echo "--- Python 导入 ---"
if [[ "$PYTHON_FOUND" -eq 1 ]]; then
  for module in kafka odf flask; do
    if "$PYTHON_BIN" -c "import $module" >/dev/null 2>&1; then
      echo "[OK] import $module"
    else
      echo "[WARN] import $module 失败（缺少对应 Python 包）"
    fi
  done
else
  echo "[WARN] Python 不可用，跳过导入检查"
fi
echo

echo "--- 端口监听（仅报告） ---"
if command -v ss >/dev/null 2>&1; then
  LISTEN_LINES="$(ss -ltnH 2>/dev/null || true)"
  for port in 9092 9000 9870 8088; do
    if printf '%s\n' "$LISTEN_LINES" | awk '{print $4}' | grep -qE "[:.]$port$"; then
      echo "[LISTEN] $port"
    else
      echo "[NOT-LISTENING] $port"
    fi
  done
else
  echo "[WARN] ss 不可用，跳过端口检查"
fi
echo

if [[ "$CORE_MISSING" -eq 0 ]]; then
  echo "RESULT: OK（核心工具、必要文件、以及可导入 kafka+odf 的 Python 已齐全；flask 缺失只记为 WARN）"
  exit 0
fi

echo "RESULT: FAILED（存在缺失的核心工具、必要文件或可用 Python 解释器）" >&2
exit 1
