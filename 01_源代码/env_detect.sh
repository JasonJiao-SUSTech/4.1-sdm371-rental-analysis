#!/usr/bin/env bash
# 共享环境探测库。调用方先设置 ROOT（脚本目录）与 BASE（项目根目录），然后：
#   source "$ROOT/env_detect.sh"
#   resolve_env [java] [kafka] [hadoop] [conf] [spark] [python]
# 不传组件名时解析全部组件。解析顺序：
#   显式环境变量 -> PATH 中的命令推导 -> 项目相对/常见候选目录 -> 明确报错。

if [[ -z "${ROOT:-}" ]]; then
  ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
fi
if [[ -z "${BASE:-}" ]]; then
  BASE="$(cd "$ROOT/.." && pwd)"
fi

ENV_FAILURES=0

env_info() {
  echo "[ENV] $*"
}

env_trace() {
  if [[ "${ENV_TRACE:-0}" == "1" ]]; then
    echo "[ENV][TRACE] $*" >&2
  fi
}

env_fail() {
  echo "[ENV][ERROR] $*" >&2
  ENV_FAILURES=$((ENV_FAILURES + 1))
}

env_is_exec() {
  [[ -n "${1:-}" && -x "$1" ]]
}

env_valid_java_home() {
  env_is_exec "$1/bin/java"
}

env_valid_kafka_home() {
  [[ -n "${1:-}" ]] && { env_is_exec "$1/bin/kafka-topics.sh" || env_is_exec "$1/bin/kafka-server-start.sh"; }
}

env_valid_hadoop_home() {
  env_is_exec "$1/bin/hdfs"
}

env_valid_spark_home() {
  env_is_exec "$1/bin/spark-submit"
}

env_resolve_command() {
  local cmd="$1"
  local found
  found="$(command -v "$cmd" 2>/dev/null || true)"
  [[ -n "$found" ]] || return 1
  if command -v readlink >/dev/null 2>&1; then
    readlink -f "$found" 2>/dev/null || printf '%s\n' "$found"
  else
    printf '%s\n' "$found"
  fi
}

env_home_from_exe() {
  local exe="$1"
  dirname "$(dirname "$exe")"
}

env_kafka_from_path() {
  local cmd found home
  for cmd in kafka-topics.sh kafka-server-start.sh; do
    found="$(env_resolve_command "$cmd" || true)"
    [[ -n "$found" ]] || continue
    home="$(env_home_from_exe "$found")"
    if env_valid_kafka_home "$home"; then
      printf '%s\n' "$home"
      return 0
    fi
  done
  return 1
}

env_try_home_candidates() {
  local kind="$1"
  shift
  local candidate validator
  for candidate in "$@"; do
    [[ -n "$candidate" ]] || continue
    env_trace "$kind 候选: $candidate"
    validator="env_valid_${kind}_home"
    if "$validator" "$candidate"; then
      printf '%s\n' "$candidate"
      return 0
    fi
  done
  return 1
}

env_prefer_equivalent_candidate() {
  local kind="$1"
  local home="$2"
  shift 2
  local resolved_home candidate resolved_candidate validator
  resolved_home="$(readlink -f "$home" 2>/dev/null || printf '%s\n' "$home")"
  validator="env_valid_${kind}_home"
  for candidate in "$@"; do
    [[ -n "$candidate" ]] || continue
    if "$validator" "$candidate"; then
      resolved_candidate="$(readlink -f "$candidate" 2>/dev/null || printf '%s\n' "$candidate")"
      if [[ "$resolved_candidate" == "$resolved_home" ]]; then
        printf '%s\n' "$candidate"
        return 0
      fi
    fi
  done
  printf '%s\n' "$home"
}

detect_java_home() {
  if [[ -n "${JAVA_HOME:-}" ]]; then
    if env_valid_java_home "$JAVA_HOME"; then
      export JAVA_HOME
      env_info "JAVA_HOME=$JAVA_HOME（来源：环境变量）"
      return 0
    fi
    env_fail "JAVA_HOME=$JAVA_HOME 无效：未找到可执行的 \$JAVA_HOME/bin/java。请修正 JAVA_HOME，或 unset 后重试。"
    return 1
  fi

  local found home
  found="$(env_resolve_command java || true)"
  if [[ -n "$found" ]]; then
    home="$(env_home_from_exe "$found")"
    if env_valid_java_home "$home"; then
      JAVA_HOME="$home"
      export JAVA_HOME
      env_info "JAVA_HOME=$JAVA_HOME（来源：PATH 中的 java：$found）"
      return 0
    fi
  fi

  env_fail "无法定位 JAVA_HOME：PATH 中没有有效的 java。请设置 JAVA_HOME，例如 JAVA_HOME=/path/to/jdk。"
  return 1
}

detect_kafka_home() {
  if [[ -n "${KAFKA_HOME:-}" ]]; then
    if env_valid_kafka_home "$KAFKA_HOME"; then
      export KAFKA_HOME
      env_info "KAFKA_HOME=$KAFKA_HOME（来源：环境变量）"
      return 0
    fi
    env_fail "KAFKA_HOME=$KAFKA_HOME 无效：未找到 kafka-topics.sh 或 kafka-server-start.sh。请修正 KAFKA_HOME。"
    return 1
  fi

  local home
  home="$(env_kafka_from_path || true)"
  if [[ -n "$home" ]]; then
    home="$(env_prefer_equivalent_candidate kafka "$home" \
      "$BASE/.runtime/kafka" \
      "$ROOT/.runtime/kafka" \
      "${HOME:-}/opt/kafka" \
      "/home/hadoop/opt/kafka" \
      "/opt/kafka" \
      "/usr/local/kafka")"
    KAFKA_HOME="$home"
    export KAFKA_HOME
    env_info "KAFKA_HOME=$KAFKA_HOME（来源：PATH 中的 Kafka 脚本）"
    return 0
  fi

  home="$(env_try_home_candidates kafka \
    "$BASE/.runtime/kafka" \
    "$ROOT/.runtime/kafka" \
    "${HOME:-}/opt/kafka" \
    "/home/hadoop/opt/kafka" \
    "/opt/kafka" \
    "/usr/local/kafka" || true)"
  if [[ -n "$home" ]]; then
    KAFKA_HOME="$home"
    export KAFKA_HOME
    env_info "KAFKA_HOME=$KAFKA_HOME（来源：候选目录）"
    return 0
  fi

  env_fail "无法定位 KAFKA_HOME。已尝试 PATH 中的 kafka-topics.sh/kafka-server-start.sh，以及候选：$BASE/.runtime/kafka、$ROOT/.runtime/kafka、${HOME:-}/opt/kafka、/home/hadoop/opt/kafka、/opt/kafka、/usr/local/kafka。请设置 KAFKA_HOME=/path/to/kafka。"
  return 1
}

detect_hadoop_home() {
  if [[ -n "${HADOOP_HOME:-}" ]]; then
    if env_valid_hadoop_home "$HADOOP_HOME"; then
      export HADOOP_HOME
      env_info "HADOOP_HOME=$HADOOP_HOME（来源：环境变量）"
      return 0
    fi
    env_fail "HADOOP_HOME=$HADOOP_HOME 无效：未找到可执行的 \$HADOOP_HOME/bin/hdfs。请修正 HADOOP_HOME。"
    return 1
  fi

  local found home
  found="$(env_resolve_command hdfs || true)"
  if [[ -n "$found" ]]; then
    home="$(env_home_from_exe "$found")"
    if env_valid_hadoop_home "$home"; then
      home="$(env_prefer_equivalent_candidate hadoop "$home" \
        "$BASE/.runtime/hadoop" \
        "$ROOT/.runtime/hadoop" \
        "/usr/local/hadoop" \
        "${HOME:-}/opt/hadoop" \
        "/opt/hadoop")"
      HADOOP_HOME="$home"
      export HADOOP_HOME
      env_info "HADOOP_HOME=$HADOOP_HOME（来源：PATH 中的 hdfs：$found）"
      return 0
    fi
  fi

  home="$(env_try_home_candidates hadoop \
    "$BASE/.runtime/hadoop" \
    "$ROOT/.runtime/hadoop" \
    "/usr/local/hadoop" \
    "${HOME:-}/opt/hadoop" \
    "/opt/hadoop" || true)"
  if [[ -n "$home" ]]; then
    HADOOP_HOME="$home"
    export HADOOP_HOME
    env_info "HADOOP_HOME=$HADOOP_HOME（来源：候选目录）"
    return 0
  fi

  env_fail "无法定位 HADOOP_HOME。已尝试 PATH 中的 hdfs，以及候选：$BASE/.runtime/hadoop、$ROOT/.runtime/hadoop、/usr/local/hadoop、${HOME:-}/opt/hadoop、/opt/hadoop。请设置 HADOOP_HOME=/path/to/hadoop。"
  return 1
}

detect_hadoop_conf_dir() {
  if [[ -n "${HADOOP_CONF_DIR:-}" ]]; then
    if [[ -d "$HADOOP_CONF_DIR" ]]; then
      export HADOOP_CONF_DIR
      env_info "HADOOP_CONF_DIR=$HADOOP_CONF_DIR（来源：环境变量）"
      return 0
    fi
    env_fail "HADOOP_CONF_DIR=$HADOOP_CONF_DIR 无效：目录不存在。请修正 HADOOP_CONF_DIR。"
    return 1
  fi

  if [[ -z "${HADOOP_HOME:-}" ]]; then
    env_fail "无法设置 HADOOP_CONF_DIR：HADOOP_HOME 未解析。请设置 HADOOP_HOME 或 HADOOP_CONF_DIR。"
    return 1
  fi

  HADOOP_CONF_DIR="$HADOOP_HOME/etc/hadoop"
  if [[ -d "$HADOOP_CONF_DIR" ]]; then
    export HADOOP_CONF_DIR
    env_info "HADOOP_CONF_DIR=$HADOOP_CONF_DIR（来源：HADOOP_HOME）"
    return 0
  fi

  env_fail "无法设置 HADOOP_CONF_DIR：默认目录 $HADOOP_CONF_DIR 不存在。请设置 HADOOP_CONF_DIR=/path/to/hadoop-conf。"
  return 1
}

detect_spark_home() {
  if [[ -n "${SPARK_HOME:-}" ]]; then
    if env_valid_spark_home "$SPARK_HOME"; then
      export SPARK_HOME
      env_info "SPARK_HOME=$SPARK_HOME（来源：环境变量）"
      return 0
    fi
    env_fail "SPARK_HOME=$SPARK_HOME 无效：未找到可执行的 \$SPARK_HOME/bin/spark-submit。请修正 SPARK_HOME。"
    return 1
  fi

  local found home
  found="$(env_resolve_command spark-submit || true)"
  if [[ -n "$found" ]]; then
    home="$(env_home_from_exe "$found")"
    if env_valid_spark_home "$home"; then
      home="$(env_prefer_equivalent_candidate spark "$home" \
        "$BASE/../spark" \
        "${HOME:-}/spark" \
        "${HOME:-}/opt/spark" \
        "/home/hadoop/opt/spark" \
        "/opt/spark")"
      SPARK_HOME="$home"
      export SPARK_HOME
      env_info "SPARK_HOME=$SPARK_HOME（来源：PATH 中的 spark-submit：$found）"
      return 0
    fi
  fi

  home="$(env_try_home_candidates spark \
    "$BASE/../spark" \
    "${HOME:-}/spark" \
    "${HOME:-}/opt/spark" \
    "/home/hadoop/opt/spark" \
    "/opt/spark" || true)"
  if [[ -n "$home" ]]; then
    SPARK_HOME="$home"
    export SPARK_HOME
    env_info "SPARK_HOME=$SPARK_HOME（来源：候选目录）"
    return 0
  fi

  env_fail "无法定位 SPARK_HOME。已尝试 PATH 中的 spark-submit，以及候选：$BASE/../spark、${HOME:-}/spark、${HOME:-}/opt/spark、/home/hadoop/opt/spark、/opt/spark。请设置 SPARK_HOME=/path/to/spark。"
  return 1
}

env_resolve_python_path() {
  local candidate="$1"
  local found
  if [[ "$candidate" == */* ]]; then
    found="$candidate"
  else
    found="$(command -v "$candidate" 2>/dev/null || true)"
  fi
  [[ -n "$found" && -x "$found" ]] || return 1
  printf '%s\n' "$found"
}

env_python_imports() {
  local python="$1"
  "$python" -c 'import kafka, odf' >/dev/null 2>&1
}

detect_python_bin() {
  local candidate found
  if [[ -n "${PYTHON_BIN:-}" ]]; then
    found="$(env_resolve_python_path "$PYTHON_BIN" || true)"
    if [[ -z "$found" ]]; then
      env_fail "PYTHON_BIN=$PYTHON_BIN 不存在或不可执行。请设置正确的 PYTHON_BIN。"
      return 1
    fi
    if env_python_imports "$found"; then
      PYTHON_BIN="$found"
      export PYTHON_BIN
      env_info "PYTHON_BIN=$PYTHON_BIN（来源：环境变量）"
      return 0
    fi
    env_fail "PYTHON_BIN=$found 无法同时导入 kafka 和 odf。请在该解释器执行 \"$found\" -m pip install -r \"$ROOT/requirements.txt\"，或设置正确的 PYTHON_BIN。"
    return 1
  fi

  for candidate in \
    "$ROOT/.venv/bin/python" \
    "${HOME:-}/opt/kafka-env/bin/python" \
    "python3"; do
    env_trace "Python 候选: $candidate"
    found="$(env_resolve_python_path "$candidate" || true)"
    [[ -n "$found" ]] || continue
    if env_python_imports "$found"; then
      PYTHON_BIN="$found"
      export PYTHON_BIN
      env_info "PYTHON_BIN=$PYTHON_BIN（来源：候选 $candidate）"
      return 0
    fi
  done

  env_fail "无法找到可同时导入 kafka 和 odf 的 Python 解释器。已尝试：$ROOT/.venv/bin/python、${HOME:-}/opt/kafka-env/bin/python、python3。请在对应环境执行 \"<python>\" -m pip install -r \"$ROOT/requirements.txt\"，或设置 PYTHON_BIN=/path/to/python。"
  return 1
}

resolve_env() {
  local components=("$@")
  local component

  if [[ ${#components[@]} -eq 0 ]]; then
    components=(java kafka hadoop conf spark python)
  fi

  ENV_FAILURES=0
  for component in "${components[@]}"; do
    case "$component" in
      java) detect_java_home || true ;;
      kafka) detect_kafka_home || true ;;
      hadoop) detect_hadoop_home || true ;;
      conf) detect_hadoop_conf_dir || true ;;
      spark) detect_spark_home || true ;;
      python) detect_python_bin || true ;;
      *) env_fail "未知环境组件：$component" ;;
    esac
  done

  local dirs=()
  if [[ -n "${JAVA_HOME:-}" ]]; then dirs+=("$JAVA_HOME/bin"); fi
  if [[ -n "${KAFKA_HOME:-}" ]]; then dirs+=("$KAFKA_HOME/bin"); fi
  if [[ -n "${HADOOP_HOME:-}" ]]; then dirs+=("$HADOOP_HOME/bin" "$HADOOP_HOME/sbin"); fi
  if [[ -n "${SPARK_HOME:-}" ]]; then dirs+=("$SPARK_HOME/bin"); fi

  local dir prefix=""
  if [[ ${#dirs[@]} -gt 0 ]]; then
    for dir in "${dirs[@]}"; do
      if [[ -d "$dir" ]]; then
        prefix="${prefix:+$prefix:}$dir"
      fi
    done
  fi
  if [[ -n "$prefix" ]]; then
    export PATH="$prefix:$PATH"
  fi

  [[ "$ENV_FAILURES" -eq 0 ]]
}
