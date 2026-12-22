#!/usr/bin/env python3
"""Real Kafka producer -> consumer -> cleaning -> source manifest and CSV export."""
import csv
import hashlib
import json
import os
import tempfile
import time
from pathlib import Path

from kafka import KafkaProducer, KafkaConsumer
from kafka.admin import KafkaAdminClient, NewTopic
from kafka.errors import TopicAlreadyExistsError
from odf.opendocument import load
from odf.table import Table, TableRow, TableCell
from odf.text import P

BASE = Path(__file__).resolve().parent.parent
ROOT = BASE / "原始数据"
OUT = BASE / "02_数据"
LOG = BASE / "03_运行记录"
BOOTSTRAP = "127.0.0.1:9092"
TOPICS = {
    "village": "rent_chengzhongcun_finalreal",
    "community": "rent_xiaoqu_finalreal",
}
SOURCES = [
    ("village", "城中村租赁参考价格.ods", TOPICS["village"]),
    ("community", "小区租赁参考价格.ods", TOPICS["community"]),
]
CLEAN_FIELDS = [
    "name",
    "district",
    "street",
    "address",
    "kind",
    "城中村单间租金",
    "城中村一房一厅租金",
    "城中村两房租金",
    "城中村三房及以上租金",
    "小区低密度租金",
    "小区多层租金",
    "小区高层租金",
]
MANIFEST_FIELDS = ["source_file", "sha256", "bytes", "sheet", "records"]


def read_table(path):
    doc = load(str(path))
    table = doc.spreadsheet.getElementsByType(Table)[0]
    sheet = table.getAttribute("name") or ""
    rows = []
    for tr in table.getElementsByType(TableRow):
        vals = []
        for cell in tr.getElementsByType(TableCell):
            rep = int(cell.getAttribute("numbercolumnsrepeated") or 1)
            text = "".join(
                (p.firstChild.data if p.firstChild else "")
                for p in cell.getElementsByType(P)
            ).strip()
            vals += [text] * min(rep, 20)
        while vals and vals[-1] == "":
            vals.pop()
        if vals:
            rows.append(vals)
    return sheet, rows


def table_rows(path):
    return read_table(path)[1]


def clean(kind, record):
    p = record["payload"]
    district = p.get("行政区")
    if not p.get("名称") or not district or district in ("-", "—"):
        return None
    prices = {k: v for k, v in p.items() if "租金" in k}
    out = {
        "name": p["名称"],
        "district": district,
        "street": p.get("街道"),
        "address": p.get("地址"),
        "kind": kind,
    }
    for key, value in prices.items():
        try:
            n = float(value)
        except (ValueError, TypeError):
            n = None
        if n is not None and (n < 0 or (kind == "community" and n == 0)):
            n = None
        out[key] = n
    return out


def load_source(kind, source_file, topic):
    path = ROOT / source_file
    raw = path.read_bytes()
    sheet, rows = read_table(path)
    return {
        "kind": kind,
        "topic": topic,
        "source_file": source_file,
        "sha256": hashlib.sha256(raw).hexdigest(),
        "bytes": len(raw),
        "sheet": sheet,
        "records": len(rows) - 1,
        "rows": rows,
    }


def build_manifest_rows(sources):
    return [
        {
            "source_file": source["source_file"],
            "sha256": source["sha256"],
            "bytes": source["bytes"],
            "sheet": source["sheet"],
            "records": source["records"],
        }
        for source in sources
    ]


def validate_pipeline_results(produced, consumed, clean_rows):
    for kind, topic in TOPICS.items():
        produced_count = produced.get(kind)
        consumed_count = consumed.get(topic)
        if produced_count is None or consumed_count is None or produced_count != consumed_count:
            raise RuntimeError(
                "Kafka produced/consumed mismatch: "
                f"topic={topic} produced={produced_count} consumed={consumed_count}"
            )
    if not clean_rows:
        raise RuntimeError(
            "Cleaned result is empty; refusing to overwrite outputs and commit offsets"
        )


def _preserve_mode(tmp_path, dest_path):
    dest = Path(dest_path)
    if dest.exists():
        os.chmod(tmp_path, dest.stat().st_mode & 0o777)


def _stage_text(path, text, encoding):
    path = Path(path)
    tmp_file = tempfile.NamedTemporaryFile(
        mode="w",
        encoding=encoding,
        newline="",
        dir=str(path.parent),
        prefix=path.name + ".",
        suffix=".tmp",
        delete=False,
    )
    tmp = Path(tmp_file.name)
    try:
        with tmp_file:
            tmp_file.write(text)
            tmp_file.flush()
            os.fsync(tmp_file.fileno())
        _preserve_mode(tmp, path)
        return tmp
    except Exception:
        try:
            tmp.unlink()
        except FileNotFoundError:
            pass
        raise


def _stage_csv(path, fieldnames, rows, encoding):
    path = Path(path)
    tmp_file = tempfile.NamedTemporaryFile(
        mode="w",
        encoding=encoding,
        newline="",
        dir=str(path.parent),
        prefix=path.name + ".",
        suffix=".tmp",
        delete=False,
    )
    tmp = Path(tmp_file.name)
    try:
        with tmp_file:
            writer = csv.DictWriter(tmp_file, fieldnames=fieldnames, lineterminator="\n")
            writer.writeheader()
            for row in rows:
                writer.writerow(row)
            tmp_file.flush()
            os.fsync(tmp_file.fileno())
        _preserve_mode(tmp, path)
        return tmp
    except Exception:
        try:
            tmp.unlink()
        except FileNotFoundError:
            pass
        raise


def write_outputs(
    clean_rows,
    produced,
    consumed,
    manifest_rows,
    out_path,
    manifest_path,
    log_path,
    json_path,
):
    validate_pipeline_results(produced, consumed, clean_rows)

    cleaned_by_kind = {}
    for row in clean_rows:
        kind = row["kind"]
        cleaned_by_kind[kind] = cleaned_by_kind.get(kind, 0) + 1
    dropped_by_kind = {
        kind: produced.get(kind, 0) - cleaned_by_kind.get(kind, 0) for kind in TOPICS
    }
    logs = {
        "broker": BOOTSTRAP,
        "topics": TOPICS,
        "produced": produced,
        "consumed": consumed,
        "cleaned_records": len(clean_rows),
        "dropped_records": sum(produced.values()) - len(clean_rows),
        "dropped_by_kind": dropped_by_kind,
        "output": str(out_path),
    }

    log_lines = [f"Apache Kafka 3.6.1 KRaft broker: {BOOTSTRAP}"]
    for kind, topic in TOPICS.items():
        log_lines.append(
            f"topic={topic} produced={produced.get(kind, 0)} consumed={consumed.get(topic, 0)}"
        )
    log_lines.append(f"cleaned_records={len(clean_rows)} output={Path(out_path).name}")
    log_lines.append(f"dropped_records={logs['dropped_records']}")
    log_lines.append(
        "dropped_by_kind="
        + " ".join(f"{kind}={dropped_by_kind.get(kind, 0)}" for kind in TOPICS)
    )
    log_lines.append(
        "simulation_scope=existing dataset replay only; Kafka transport and cleaning "
        "were actually run; HDFS storage is handled by run_hdfs_spark.sh"
    )
    log_text = "\n".join(log_lines) + "\n"
    json_text = json.dumps(logs, ensure_ascii=False, indent=2)

    normalized_rows = [
        {field: row.get(field) for field in CLEAN_FIELDS} for row in clean_rows
    ]
    staged = []
    try:
        staged.append(
            (
                _stage_csv(manifest_path, MANIFEST_FIELDS, manifest_rows, "utf-8-sig"),
                Path(manifest_path),
            )
        )
        staged.append(
            (
                _stage_csv(out_path, CLEAN_FIELDS, normalized_rows, "utf-8-sig"),
                Path(out_path),
            )
        )
        staged.append((_stage_text(log_path, log_text, "utf-8"), Path(log_path)))
        staged.append((_stage_text(json_path, json_text, "utf-8"), Path(json_path)))
        for tmp, dest in staged:
            os.replace(tmp, dest)
        staged.clear()
        return logs
    finally:
        for tmp, _ in staged:
            try:
                tmp.unlink()
            except FileNotFoundError:
                pass


def main():
    admin = KafkaAdminClient(bootstrap_servers=BOOTSTRAP, client_id="rent-admin")
    try:
        existing = set(admin.list_topics())
        for topic in TOPICS.values():
            if topic not in existing:
                try:
                    admin.create_topics(
                        [NewTopic(topic, num_partitions=1, replication_factor=1)]
                    )
                except TopicAlreadyExistsError:
                    pass
    finally:
        admin.close()

    sources = [load_source(*source) for source in SOURCES]
    manifest_rows = build_manifest_rows(sources)

    producer = KafkaProducer(
        bootstrap_servers=BOOTSTRAP,
        acks="all",
        retries=5,
        value_serializer=lambda x: json.dumps(x, ensure_ascii=False).encode("utf-8"),
    )
    count = {}
    try:
        for source in sources:
            rows = source["rows"]
            headers = rows[0]
            n = 0
            for idx, row in enumerate(rows[1:], start=1):
                data = dict(zip(headers, row))
                if source["kind"] == "village":
                    data = {
                        "名称": data.get("城中村名称"),
                        "行政区": data.get("行政区"),
                        "街道": data.get("街道"),
                        "地址": data.get("园区地址"),
                        "城中村单间租金": data.get("城中村单间租金"),
                        "城中村一房一厅租金": data.get("城中村一房一厅租金"),
                        "城中村两房租金": data.get("城中村两房租金"),
                        "城中村三房及以上租金": data.get("城中村三房及以上租金"),
                    }
                else:
                    data = {
                        "名称": data.get("小区名称"),
                        "行政区": data.get("行政区"),
                        "街道": data.get("街道"),
                        "地址": data.get("地址"),
                        "小区低密度租金": data.get("小区低密度租金"),
                        "小区多层租金": data.get("小区多层租金"),
                        "小区高层租金": data.get("小区高层租金"),
                    }
                rec = {
                    "source_file": source["source_file"],
                    "source_sha256": source["sha256"],
                    "record_id": idx,
                    "record": data,
                }
                producer.send(source["topic"], key=str(idx).encode(), value=rec)
                n += 1
            producer.flush()
            count[source["kind"]] = n
    finally:
        producer.close()

    consumer = KafkaConsumer(
        *TOPICS.values(),
        bootstrap_servers=BOOTSTRAP,
        group_id="rent-cleaning-finalreal",
        auto_offset_reset="earliest",
        enable_auto_commit=False,
        value_deserializer=lambda b: json.loads(b.decode("utf-8")),
    )
    clean_rows = []
    raw_count = {topic: 0 for topic in TOPICS.values()}
    expected = {TOPICS[kind]: count[kind] for kind in count}
    deadline = time.monotonic() + 30.0
    drained_after_expected = False
    while time.monotonic() < deadline:
        batch = consumer.poll(timeout_ms=1000)
        if batch:
            for tp, messages in batch.items():
                kind = "village" if tp.topic == TOPICS["village"] else "community"
                for msg in messages:
                    raw_count[tp.topic] += 1
                    row = clean(kind, {"payload": msg.value["record"]})
                    if row:
                        clean_rows.append(row)
            drained_after_expected = False
            continue
        if all(raw_count[topic] >= expected[topic] for topic in expected):
            if drained_after_expected:
                break
            drained_after_expected = True

    out_path = OUT / "cleaned_rentals.csv"
    manifest_path = OUT / "source_manifest.csv"
    log_path = LOG / "kafka_pipeline_run.log"
    json_path = LOG / "kafka_pipeline_run.json"

    try:
        logs = write_outputs(
            clean_rows,
            count,
            raw_count,
            manifest_rows,
            out_path,
            manifest_path,
            log_path,
            json_path,
        )
        consumer.commit()
    finally:
        consumer.close()

    print(json.dumps(logs, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
