#!/usr/bin/env bash
set -euo pipefail

ROOT="$(cd "$(dirname "$0")" && pwd)"
BASE="$(cd "$ROOT/.." && pwd)"

source "$ROOT/env_detect.sh"

if ! resolve_env java kafka python; then
  exit 1
fi

cd "$BASE"

if ! "$PYTHON_BIN" -c 'import kafka, odf' >/dev/null 2>&1; then
  echo "ERROR: 缺少 Python 依赖 kafka 或 odf；请先执行: \"$PYTHON_BIN\" -m pip install -r 01_源代码/requirements.txt" >&2
  exit 1
fi

java_version_line="$("$JAVA_HOME/bin/java" -version 2>&1 | sed -n '1p')"
java_major="$(printf '%s\n' "$java_version_line" | sed -n 's/.*version "\([0-9][0-9.]*\).*/\1/p' | sed -n '1p')"
java_major="${java_major%%.*}"
if [[ "$java_major" == "1" ]]; then
  java_major="$(printf '%s\n' "$java_version_line" | sed -n 's/.*version "1\.\([0-9][0-9]*\).*/\1/p' | sed -n '1p')"
fi

if [[ -z "${KAFKA_OPTS:-}" && "$java_major" =~ ^[0-9]+$ && "$java_major" -ge 21 ]]; then
  export KAFKA_OPTS="--add-opens java.base/java.nio=ALL-UNNAMED"
  echo "INFO: 检测到 Java 主版本 $java_major，自动设置 KAFKA_OPTS=$KAFKA_OPTS" >&2
fi

if ! "$KAFKA_HOME/bin/kafka-broker-api-versions.sh" --bootstrap-server 127.0.0.1:9092 >/dev/null 2>&1; then
 "$KAFKA_HOME/bin/kafka-storage.sh" format -t "$(cat 06_配置/kafka-cluster-id.txt)" -c 06_配置/kafka-server.properties --ignore-formatted
 nohup "$KAFKA_HOME/bin/kafka-server-start.sh" 06_配置/kafka-server.properties > 03_运行记录/kafka-broker.log 2>&1 &
 for i in $(seq 1 60); do "$KAFKA_HOME/bin/kafka-broker-api-versions.sh" --bootstrap-server 127.0.0.1:9092 >/dev/null 2>&1 && break; sleep 2; done
fi

if ! "$KAFKA_HOME/bin/kafka-broker-api-versions.sh" --bootstrap-server 127.0.0.1:9092 >/dev/null 2>&1; then
  echo "ERROR: Kafka 启动后仍不可达（127.0.0.1:9092）。" >&2
  if [[ -f 03_运行记录/kafka-broker.log ]]; then
    echo "----- 03_运行记录/kafka-broker.log (tail -n 50) -----" >&2
    tail -n 50 03_运行记录/kafka-broker.log >&2
  else
    echo "未找到 03_运行记录/kafka-broker.log" >&2
  fi
  exit 1
fi

"$PYTHON_BIN" "$ROOT/real_kafka_pipeline.py"
