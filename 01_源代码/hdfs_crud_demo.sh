#!/usr/bin/env bash
set -euo pipefail

ROOT="$(cd "$(dirname "$0")" && pwd)"
BASE="$(cd "$ROOT/.." && pwd)"

source "$ROOT/env_detect.sh"

if ! resolve_env java hadoop conf; then
  exit 1
fi

cd "$BASE"

SOURCE_FILE="$BASE/02_数据/cleaned_rentals.csv"
if [[ ! -f "$SOURCE_FILE" ]]; then
  echo "ERROR: 缺少清洗数据文件：$SOURCE_FILE" >&2
  exit 1
fi

if ! hdfs dfsadmin -report >/dev/null 2>&1; then
  echo "ERROR: HDFS 未就绪（hdfs dfsadmin -report 失败）。请先启动 NameNode/DataNode，或先运行 run_hdfs_spark.sh；本脚本不会自动启动 HDFS。" >&2
  exit 1
fi

TMP=$(mktemp -d)
trap 'rm -rf "$TMP"' EXIT

CRUD_DIR=/rental-project/crud
CRUD_FILE=/rental-project/crud/rental_records.csv

hdfs dfs -mkdir -p "$CRUD_DIR"
hdfs dfs -put -f "$SOURCE_FILE" "$CRUD_FILE"

printf '\n[READ/QUERY] initial records\n'
hdfs dfs -cat "$CRUD_FILE" | wc -l
hdfs dfs -cat "$CRUD_FILE" | grep -E '^(恩上村|圳美旧村),'

printf '\n[INSERT] append CRUD测试村\n'
printf 'CRUD测试村,南山区,测试街道,测试地址,village,1000.0,1500.0,2000.0,2500.0,,,\n' > "$TMP/crud_insert.csv"
if [[ "$(awk -F',' 'NR == 1 {print NF}' "$TMP/crud_insert.csv")" -ne 12 ]]; then
  echo "ERROR: 插入记录不是 12 列，拒绝写入。" >&2
  exit 1
fi
hdfs dfs -appendToFile "$TMP/crud_insert.csv" "$CRUD_FILE"
hdfs dfs -cat "$CRUD_FILE" | wc -l

printf '\n[UPDATE] 恩上村单间租金 955.0 -> 999.0\n'
hdfs dfs -cat "$CRUD_FILE" > "$TMP/rental_records.csv"
sed -i '/^恩上村,/ s/,village,955\.0,/,village,999.0,/' "$TMP/rental_records.csv"
hdfs dfs -put -f "$TMP/rental_records.csv" "$CRUD_FILE"
hdfs dfs -cat "$CRUD_FILE" | wc -l
hdfs dfs -cat "$CRUD_FILE" | grep -E '^恩上村,'

printf '\n[DELETE] remove 圳美旧村 (unique target)\n'
TARGET_COUNT="$(hdfs dfs -cat "$CRUD_FILE" | grep -c '^圳美旧村,' || true)"
if [[ "$TARGET_COUNT" -ne 1 ]]; then
  echo "ERROR: 删除前 圳美旧村 匹配数为 $TARGET_COUNT，预期 1；拒绝删除。" >&2
  exit 1
fi
echo "圳美旧村 matches before delete: $TARGET_COUNT"
hdfs dfs -cat "$CRUD_FILE" > "$TMP/rental_records.csv"
grep -v '^圳美旧村,' "$TMP/rental_records.csv" > "$TMP/rental_records.delete.csv"
hdfs dfs -put -f "$TMP/rental_records.delete.csv" "$CRUD_FILE"
hdfs dfs -cat "$CRUD_FILE" | wc -l
TARGET_COUNT="$(hdfs dfs -cat "$CRUD_FILE" | grep -c '^圳美旧村,' || true)"
echo "圳美旧村 matches after delete: $TARGET_COUNT"

printf '\n[FINAL] query 恩上村 / CRUD测试村; confirm 圳美旧村 absent; 新屋村 retained\n'
hdfs dfs -cat "$CRUD_FILE" | grep -E '^(恩上村|CRUD测试村),'
TARGET_COUNT="$(hdfs dfs -cat "$CRUD_FILE" | grep -c '^圳美旧村,' || true)"
echo "圳美旧村 matches: $TARGET_COUNT"
NEW_VILLAGE_COUNT="$(hdfs dfs -cat "$CRUD_FILE" | grep -c '^新屋村,' || true)"
echo "新屋村 matches (unchanged): $NEW_VILLAGE_COUNT"
hdfs dfs -ls "$CRUD_DIR"
