# 深圳租房租金空间差异分析与可视化

基于 Kafka、HDFS、Spark 与 Flask 的深圳城中村/小区租赁参考价格全流程数据分析项目。本 README 说明当前工作区的运行入口、跨机器环境探测、依赖与运行注意事项；项目在原有报告、README 与答辩 PPT 基础上补充了 Spark MLlib KMeans 聚类结果，并统一了小区租金单位标注。

## 目录结构

```text
final_pro/project_clean/project/
├── 01_源代码/           # 环境探测、Kafka 生产消费、HDFS CRUD、Spark SQL + MLlib 分析、可视化页面、运行脚本
├── 02_数据/             # 清洗数据、按行政区分组汇总文件、KMeans 聚类结果、源文件清单
├── 03_运行记录/         # Kafka、HDFS CRUD、Spark SQL 与 MLlib 运行日志
├── 04_截图/             # 实机运行截图（16 张）
├── 05_图表/             # 空间差异图表与 KMeans 聚类图
├── 06_配置/             # HDFS / Kafka 配置与 cluster id
├── 原始数据/            # ODS/XLSX 源数据与作业要求文档
├── README.md            # 本说明
├── 深圳租房租金空间差异分析与可视化.docx
├── 深圳租房租金空间差异分析与可视化.pdf
└── 深圳租房租金空间差异分析与可视化_答辩.pptx
```

`01_源代码/env_detect.sh` 是共享环境探测库，由 `run_kafka_pipeline.sh`、`run_hdfs_spark.sh`、`hdfs_crud_demo.sh`、`check_env.sh` 共同调用。

## 跨机器环境探测顺序

四个脚本使用同一套探测函数，按以下优先级解析工具路径：

1. **显式环境变量**：`JAVA_HOME`、`KAFKA_HOME`、`HADOOP_HOME`、`HADOOP_CONF_DIR`、`SPARK_HOME`、`PYTHON_BIN`。显式设置的值优先；如果显式值无效，脚本会报错退出，不会静默改用其他路径。
2. **由 PATH 中的命令推导**：`java`、`hdfs`、`spark-submit`、`kafka-topics.sh` / `kafka-server-start.sh`。
3. **候选目录**（按存在性依次尝试）：
   - Kafka：`$ROOT/.runtime/kafka` → `$HOME/opt/kafka` → `/home/hadoop/opt/kafka` → `/opt/kafka` → `/usr/local/kafka`
   - Hadoop：`$ROOT/.runtime/hadoop` → `/usr/local/hadoop` → `$HOME/opt/hadoop` → `/opt/hadoop`
   - Spark：`$BASE/../spark` → `$HOME/opt/spark` → `/home/hadoop/opt/spark` → `/opt/spark`
4. **仍找不到则明确报错**：错误信息会列出已尝试的候选和环境变量覆盖示例。

其中 `ROOT` 是 `01_源代码/` 目录，`BASE` 是项目根目录。脚本会验证候选目录中的目标可执行文件确实存在。

**Python 解释器单独按以下顺序选择**，并且必须实际执行 `import kafka, odf` 成功：

1. 显式 `PYTHON_BIN`；
2. `$ROOT/.venv/bin/python`；
3. `$HOME/opt/kafka-env/bin/python`；
4. `python3`。

`flask` 缺失不会导致脚本失败，`check_env.sh` 会以 `WARN` 报告，供 Flask 页面使用。

## 当前机器环境

项目报告生成时的环境与当前机器环境不同：

| 组件 | 报告原始运行环境 | 当前机器 |
|---|---|---|
| Python | Python 3.10 | Python 3.12.3 |
| Java | Java 11 | OpenJDK 21.0.13.1 |
| Hadoop | Hadoop 3.3.6 | Hadoop 3.5.0 |
| Spark | Spark 3.5.3 | Spark 4.3.0 |
| Kafka | Kafka 3.6.1 | Kafka 3.6.1 |

当前机器的关键事实：

- Kafka 发行版：`/home/hadoop/opt/kafka`
- Python Kafka 客户端环境：`/home/hadoop/opt/kafka-env`
- `kafka-env` 当前版本：`kafka-python 3.0.13`、`odfpy 1.4.1`、`Flask 3.1.3`
- 系统 `python3` 有 `odf` 但没有 `kafka`；`check_env.sh` 会自动选择 `kafka-env`，不要假设系统 `python3` 已安装 Kafka 客户端。
- 当前报告环境中的 Python 3.10 / Java 11 等是历史运行环境，不是当前机器的默认工具版本。

## Python 依赖安装

项目脚本不会自动执行 `pip install`。当前验证组合为 `kafka-python 3.0.13`、`odfpy 1.4.1`、`Flask 3.1.3`；`requirements.txt` 已同步为：

- `kafka-python==3.0.13`（导入名 `kafka`）
- `odfpy==1.4.1`（导入名 `odf`）
- `Flask==3.1.3`（导入名 `flask`）

当前机器可直接在 `kafka-env` 中安装/核对完整清单：

```bash
/home/hadoop/opt/kafka-env/bin/python -m pip install -r 01_源代码/requirements.txt
```

如准备使用新的虚拟环境，可在该环境中安装同一份清单（前提是该环境具备可用的 venv/pip）：

```bash
python3 -m venv .venv
.venv/bin/python -m pip install -r 01_源代码/requirements.txt
```

探测逻辑会优先选择 `$ROOT/.venv/bin/python`；如果使用其他虚拟环境，请设置 `PYTHON_BIN`。无论使用哪种环境，至少要能同时导入 `kafka` 和 `odf`。

`spark_hdfs_analysis.py` 使用的 `pyspark` 由 Spark 发行版通过 `spark-submit` 提供，不在 `requirements.txt` 中。

## 运行顺序

在项目根目录执行：

```bash
bash 01_源代码/check_env.sh
bash 01_源代码/run_kafka_pipeline.sh
bash 01_源代码/run_hdfs_spark.sh
bash 01_源代码/hdfs_crud_demo.sh

# 使用已安装 Flask 的解释器启动页面；当前机器为 kafka-env
/home/hadoop/opt/kafka-env/bin/python 01_源代码/visualization_dashboard.py
```

说明：

- `check_env.sh` 只读，不启动服务、不安装包；核心工具、必要文件以及能导入 `kafka`+`odf` 的 Python 都存在时退出 0；`flask` 缺失只打印 WARN。
- `run_kafka_pipeline.sh` 一次完成采集/回放、消费和清洗；如果 Kafka 未运行，脚本会按原逻辑启动 Kafka。`real_kafka_pipeline.py` 同时生成 `02_数据/source_manifest.csv`，记录两份 ODS 的 `source_file,sha256,bytes,sheet,records`。
- `run_hdfs_spark.sh` 负责上传源数据/清洗数据到 HDFS、提交 Spark SQL 分析并下载汇总 CSV；如果 HDFS 未运行，脚本会按原逻辑启动 NameNode/DataNode。下载完成后，脚本继续提交 `spark_mllib_cluster.py`，在两张行政区汇总表上运行 Spark MLlib KMeans，输出 `02_数据/district_kmeans.csv` 和 `03_运行记录/spark-mllib-kmeans.log`。
- `hdfs_crud_demo.sh` 不自动启动 HDFS。它要求 HDFS 已就绪；未就绪时会报错退出，不写 HDFS。按上述顺序运行时，HDFS 应由 `run_hdfs_spark.sh` 启动或已手动启动。
- `hdfs_crud_demo.sh` 在 `/rental-project/crud/rental_records.csv` 的完整 6360 条租赁副本上演示 READ、INSERT、UPDATE、DELETE；每次运行都会从 `02_数据/cleaned_rentals.csv` 重新上传副本，原始 `/rental-project/raw`、`/rental-project/clean` 不变。
- 演示目标：INSERT 为 `CRUD测试村`，UPDATE 为 `恩上村`（单间租金 955.0→999.0），DELETE 为唯一记录 `圳美旧村`（删除前脚本校验匹配数为 1）；`新屋村` 有 5 条同名但不同地址的记录，因此不拿它做删除目标。
- HDFS 是文件级/append 语义；脚本的 UPDATE/DELETE 通过把文件读到本地临时目录、定向修改/过滤后用 `hdfs dfs -put -f` 重写实现，不是行级随机更新。
- 本阶段只做 HDFS 存储/CRUD，不运行 `run_hdfs_spark.sh`/Spark，不创建 `/rental-project/analysis`；Spark 分析与两张汇总表由队友分析部分负责。
- 如已导出 `PYTHON_BIN`，也可用 `"$PYTHON_BIN" 01_源代码/visualization_dashboard.py` 启动页面；该解释器需要能导入 `flask`。

本 README 不声明数据链路已经重跑通过；实际结果以执行日志和测试证据为准。

### Java 21 与 KAFKA_OPTS

`run_kafka_pipeline.sh` 会检查当前 Java 主版本。当 `KAFKA_OPTS` 未设置且 Java 主版本 >= 21 时，脚本自动设置：

```bash
export KAFKA_OPTS="--add-opens java.base/java.nio=ALL-UNNAMED"
```

如果用户已显式设置 `KAFKA_OPTS`，脚本不会覆盖。也可以手动运行：

```bash
KAFKA_OPTS="--add-opens java.base/java.nio=ALL-UNNAMED" \
  bash 01_源代码/run_kafka_pipeline.sh
```

## 环境变量覆盖

| 变量 | 解析优先级 |
|---|---|
| `JAVA_HOME` | 显式设置 → PATH 中的 `java` 推导 → 报错 |
| `KAFKA_HOME` | 显式设置 → PATH 中的 Kafka 脚本 → 候选目录 |
| `HADOOP_HOME` | 显式设置 → PATH 中的 `hdfs` → 候选目录 |
| `HADOOP_CONF_DIR` | 显式设置 → `$HADOOP_HOME/etc/hadoop` |
| `SPARK_HOME` | 显式设置 → PATH 中的 `spark-submit` → 候选目录 |
| `PYTHON_BIN` | 显式设置 → `$ROOT/.venv/bin/python` → `$HOME/opt/kafka-env/bin/python` → `python3`，且必须能导入 `kafka`+`odf` |

示例：

```bash
KAFKA_HOME=/custom/kafka JAVA_HOME=/custom/jdk \
  bash 01_源代码/run_kafka_pipeline.sh

HADOOP_HOME=/custom/hadoop SPARK_HOME=/custom/spark \
  bash 01_源代码/run_hdfs_spark.sh

HADOOP_HOME=/custom/hadoop SPARK_HOME=/custom/spark \
  bash 01_源代码/check_env.sh

PYTHON_BIN=/custom/python bash 01_源代码/check_env.sh
```

## Spark MLlib KMeans 聚类

为补足作业中 machine learning algorithm 的要求，Spark SQL 分组统计之后增加了一步 Spark MLlib 无监督聚类：

- 代码：`01_源代码/spark_mllib_cluster.py`
- 特征：`02_数据/village_by_district.csv` 与 `02_数据/community_by_district.csv` 按 `district` 连接后的 7 项租金均值（城中村 4 项 + 小区 3 项）
- 流程：`VectorAssembler` → `StandardScaler`（withMean=True, withStd=True） → `KMeans(k=3, seed=42, maxIter=50)`
- 结果文件：`02_数据/district_kmeans.csv`；日志：`03_运行记录/spark-mllib-kmeans.log`；图：`05_图表/图3_KMeans行政区聚类.png`；截图：`04_截图/16_mllib_kmeans.png`
- 聚类结果：核心租金区 = 福田区、南山区、罗湖区；中间租金区 = 宝安区、盐田区、龙华区；外围租金区 = 龙岗区、光明区、坪山区、大鹏新区
- 运行结果：2 轮收敛，cost = 4.9488896
- 口径提醒：StandardScaler 只用于 KMeans 的距离计算，避免 7 个特征因单位量纲不同而由大数值主导；城中村（元/月）与小区（元/m²/月）仍不能直接比较绝对值。

## 重跑覆盖警告

**重跑会覆盖现有数据与日志证据。** 如果当前报告、截图和结论需要保留，请先备份以下目录：

- `02_数据/`：`cleaned_rentals.csv`、`source_manifest.csv`、`village_by_district.csv`、`community_by_district.csv` 等会被重新生成/覆盖。
- `03_运行记录/`：`kafka_pipeline_run.log`、`kafka_pipeline_run.json`（如生成）、`kafka-broker.log`（如触发 Kafka 启动）、`spark-analysis.log` 会被重写或新增。
- HDFS 上的 `/rental-project/raw`、`/rental-project/clean`、`/rental-project/analysis` 会被 `run_hdfs_spark.sh` 重新上传或覆盖。
- `/rental-project/crud/rental_records.csv` 会被 `hdfs_crud_demo.sh` 每次从 `02_数据/cleaned_rentals.csv` 重置；该脚本只写这个副本，不改 raw/clean/analysis。

本 README 只解决运行入口与路径；项目报告中的原始运行记录、截图和结论不会因本说明改变。
