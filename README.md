# 深圳租房租金空间差异分析与可视化

基于 Kafka、HDFS、Spark（SQL + MLlib）与 Flask 的深圳城中村/小区租赁参考价格全流程数据分析项目。本 README 说明当前工作区的运行入口、跨机器环境探测、依赖与运行注意事项；项目在 Spark SQL 行政区/街道双粒度统计基础上，完整实现了去共线 KMeans 无监督聚类与 k 值评估、三模型监督回归与小区估值预测、Apple HIG 三标签交互式估价平台，并已同步更新新版项目报告（DOCX/PDF）与 22 页答辩 PPT。

## 目录结构

```text
project/
├── 01_源代码/           # 环境探测、一键编排、Kafka 生产消费、HDFS CRUD、Spark SQL + MLlib（聚类/回归）、图表生成、交互估价平台
├── 02_数据/             # 12 份 CSV：清洗数据、源文件清单、双粒度汇总表、KMeans 聚类与评估、回归对比、预测网格与估值表
├── 03_运行记录/         # Kafka、HDFS CRUD、Spark SQL 与 MLlib（聚类/回归）运行日志
├── 04_截图/             # 实机运行与交互页面截图（18 张）
├── 05_图表/             # 空间差异图、KMeans 聚类与评估图、回归评估与预测图（5 张）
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
   - Kafka：`$BASE/.runtime/kafka` → `$ROOT/.runtime/kafka` → `$HOME/opt/kafka` → `/home/hadoop/opt/kafka` → `/opt/kafka` → `/usr/local/kafka`
   - Hadoop：`$BASE/.runtime/hadoop` → `$ROOT/.runtime/hadoop` → `/usr/local/hadoop` → `$HOME/opt/hadoop` → `/opt/hadoop`
   - Spark：`$BASE/../spark` → `$HOME/spark` → `$HOME/opt/spark` → `/home/hadoop/opt/spark` → `/opt/spark`
4. **仍找不到则明确报错**：错误信息会列出已尝试的候选和环境变量覆盖示例。

其中 `ROOT` 是 `01_源代码/` 目录，`BASE` 是项目根目录。脚本会验证候选目录中的目标可执行文件确实存在。

**Python 解释器单独按以下顺序选择**，并且必须实际执行 `import kafka, odf` 成功：

1. 显式 `PYTHON_BIN`；
2. `$ROOT/.venv/bin/python`；
3. `$HOME/opt/kafka-env/bin/python`；
4. `python3`。

`flask` 缺失不会导致脚本失败，`check_env.sh` 会以 `WARN` 报告，供 Flask 页面使用。

## 已验证运行环境

项目已在焦正铖本机与队友验证机两套环境中核验，组件版本如下：

| 组件 | 焦正铖本机（Spark 实跑、日志与截图环境） | 队友验证机（`/home/hadoop`） |
|---|---|---|
| Python | Python 3.10.12（`/usr/bin/python3`，含 `kafka-python`/`odfpy`/`Flask`/`matplotlib`） | Python 3.12.3（`/home/hadoop/opt/kafka-env`） |
| Java | OpenJDK 11 | OpenJDK 21.0.13.1 |
| Hadoop | Hadoop 3.3.6（项目内 `.runtime/hadoop`） | Hadoop 3.5.0 |
| Spark | Spark 3.5.3（`/home/jzc/spark`） | Spark 4.3.0 |
| Kafka | Kafka 3.6.1（项目内 `.runtime/kafka`） | Kafka 3.6.1（`/home/hadoop/opt/kafka`） |

说明：`.runtime/` 已列入 `.gitignore` 不会随仓库克隆；全新克隆时需自行安装 Hadoop/Kafka/Spark 或通过环境变量指定路径。

队友验证机的关键事实：

- Kafka 发行版：`/home/hadoop/opt/kafka`
- Python Kafka 客户端环境：`/home/hadoop/opt/kafka-env`
- `kafka-env` 当前版本：`kafka-python 3.0.13`、`odfpy 1.4.1`、`Flask 3.1.3`
- 系统 `python3` 有 `odf` 但没有 `kafka`；`check_env.sh` 会自动选择 `kafka-env`，不要假设系统 `python3` 已安装 Kafka 客户端。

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

在项目根目录执行（推荐一键入口）：

```bash
bash 01_源代码/run_all.sh
```

也可以分步执行：

```bash
bash 01_源代码/check_env.sh
bash 01_源代码/run_kafka_pipeline.sh
bash 01_源代码/run_hdfs_spark.sh
bash 01_源代码/hdfs_crud_demo.sh

# 使用已安装 Flask 的解释器启动交互可视化平台
python3 01_源代码/visualization_dashboard.py   # 焦正铖本机
/home/hadoop/opt/kafka-env/bin/python 01_源代码/visualization_dashboard.py   # 队友验证机
```

说明：

- `run_all.sh` 一键按顺序执行环境检查、Kafka 启动/回放/清洗、HDFS 上传与 Spark SQL/MLlib 全流程（含绘图）、以及 HDFS 全量副本 CRUD 验证（日志写入 `03_运行记录/hdfs-crud.log`）。
- `check_env.sh` 只读，不启动服务、不安装包；核心工具、必要文件以及能导入 `kafka`+`odf` 的 Python 都存在时退出 0；`flask` 缺失只打印 WARN。
- `run_kafka_pipeline.sh` 一次完成采集/回放、消费和清洗；消费端按预期消息数自动排空退出（不再空等 30 秒超时），且统一使用 Unix LF 换行。`real_kafka_pipeline.py` 同时生成 `02_数据/source_manifest.csv`，记录两份 ODS 的 `source_file,sha256,bytes,sheet,records`。
- `run_hdfs_spark.sh` 负责上传源数据/清洗数据到 HDFS（若 HDFS 未运行会自动启动 NameNode/DataNode 并等待退出 safemode）、依次提交 `spark_hdfs_analysis.py`（输出行政区与街道两级 Spark SQL 汇总到 HDFS `/rental-project/analysis/`）、`spark_mllib_cluster.py`（从 HDFS 读取汇总表执行去共线特征的 KMeans 聚类、$k=2..6$ 评估与街道级验证，并写回 HDFS）与 `spark_mllib_regression.py`（串联 KMeans 街道梯队与城中村锚点，对比 `LinearRegression` / `RandomForestRegressor` / `GBTRegressor` 并产出估值表与预测网格），随后将全部 10 张 CSV 下载到 `02_数据/`；若当前 Python 环境安装了 `matplotlib`，还会自动调用 `plot_spark_results.py` 生成 5 张图表到 `05_图表/`。
- `hdfs_crud_demo.sh` 不自动启动 HDFS。它要求 HDFS 已就绪；未就绪时会报错退出，不写 HDFS。按上述顺序运行时，HDFS 应由 `run_hdfs_spark.sh` 启动或已手动启动。
- `hdfs_crud_demo.sh` 在 `/rental-project/crud/rental_records.csv` 的完整 6360 条租赁副本上演示 READ、INSERT、UPDATE、DELETE；每次运行都会从 `02_数据/cleaned_rentals.csv` 重新上传副本，原始 `/rental-project/raw`、`/rental-project/clean` 不变。
- 演示目标：INSERT 为 `CRUD测试村`，UPDATE 为 `恩上村`（单间租金 955.0→999.0），DELETE 为唯一记录 `圳美旧村`（删除前脚本校验匹配数为 1）；`新屋村` 有 5 条同名但不同地址的记录，因此不拿它做删除目标。
- HDFS 是文件级/append 语义；脚本的 UPDATE/DELETE 通过把文件读到本地临时目录、定向修改/过滤后用 `hdfs dfs -put -f` 重写实现，不是行级随机更新。
- `visualization_dashboard.py`（`http://127.0.0.1:8088/`，使用 Werkzeug `make_server` 干净启动、无红字警告）采用极简 Apple HIG 浅/深色双主题与三标签切换（`智能估价` / `空间分布` / `模型评估`，支持 `?tab=estimator|spatial|model`）：提供「深圳租金智能估价器」（`/api/predict` 实时估值）、可点击带入估价的小区高性价比/高溢价 Top 10 榜单、行政区租金对比条形图、69 街道梯队筛选查询、回归模型与 KMeans 关键指标及 `05_图表/` 静态图预览（`/charts/<filename>`）。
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

## Spark MLlib KMeans 聚类与验证

为补足作业中 machine learning algorithm 与结果绘图要求，Spark SQL 分组统计（行政区 + 街道两级）之后执行 Spark MLlib 无监督聚类与参数评估（全流程读写 HDFS，亦支持 `--local` 离线回退）：

- 代码：`01_源代码/spark_mllib_cluster.py`（模型训练与评估）、`01_源代码/plot_spark_results.py`（可复现图表生成）
- **特征去共线**：原始数据中城中村 4 类房型租金按固定比例换算（约 1 : 1.54 : 2.37 : 2.98），全部输入会给城中村赋予 4 倍距离权重；因此行政区级聚类去除重复的 3 项衍生房型，使用 4 项独立特征：`studio_avg`、`low_density_avg`、`midrise_avg`、`highrise_avg`。
- **流程与评估**：`VectorAssembler` → `StandardScaler(withMean=True, withStd=True)` → `KMeans(k=2..6, seed=42, maxIter=50)`，使用 WSSSE（`trainingCost`）与 `ClusteringEvaluator` 轮廓系数（`squaredEuclidean`）综合确定 `k=3`。
- **街道级验证**：在同时具备城中村与小区高层均值的 69 个街道上，使用 `studio_avg`、`highrise_avg` 两项核心特征重复相同聚类与 $k=2..6$ 评估，划分出高租金街道（4 个：蛇口、粤海、沙河、沙头）、中租金街道（23 个，含龙华区民治街道）与低租金街道（42 个）。
- **主要指标（Spark 3.5.3 实跑日志）**：
  - 行政区级（n=10，4 项去共线特征）：`k=2` Cost=6.6753 / Silhouette=0.8582；`k=3` Cost=3.0793 / Silhouette=0.7543（2 轮收敛，选用）；`k=4` Cost=1.1117 / Silhouette=0.7507；`k=5` Cost=0.7855 / Silhouette=0.5086；`k=6` Cost=2.4468 / Silhouette=0.3968。
  - 街道级（n=69，2 项核心特征）：`k=2` Cost=26.7043 / Silhouette=0.8514；`k=3` Cost=20.2751 / Silhouette=0.7609（2 轮收敛，选用）；`k=4` Cost=9.8502 / Silhouette=0.7168；`k=5` Cost=6.1926 / Silhouette=0.7603；`k=6` Cost=5.0049 / Silhouette=0.7155。
- **选择 `k=3` 的说明**：`k=2` 轮廓系数最高（0.8582），但只能区分“核心/非核心”，无法刻画中间梯队；`k=4` 轮廓系数（0.7507）与 `k=3`（0.7543）几乎相同，但 10 个样本分 4 簇平均每簇不到 3 个区，解释意义有限；行政区 `k=6` Cost（2.4468）高于 `k=5`（0.7855）是固定 `seed=42` 单次初始化陷入局部最优（KMeans 只保证局部最优），不影响 `k=3` 结论；街道级标签按簇中心相对高低命名，“高租金街道”4 个主要由小区高层租金显著偏高拉出，“中租金街道”23 个涵盖福田/罗湖/南山大部分街道及宝安新安、西乡与龙华民治。
- **行政区聚类结果（与去共线前一致，更加稳健）**：核心租金区 = 福田区、南山区、罗湖区；中间租金区 = 宝安区、盐田区、龙华区；外围租金区 = 龙岗区、光明区、坪山区、大鹏新区。
- **HDFS 与本地产物**：HDFS `/rental-project/analysis/` 共 10 个目录（含下述监督回归 3 个目录）；导出到 `02_数据/` 为 `village_by_district.csv`、`community_by_district.csv`、`village_by_street.csv`、`community_by_street.csv`、`district_kmeans.csv`、`kmeans_k_eval.csv`、`street_kmeans.csv`、`regression_model_eval.csv`、`rent_prediction_grid.csv`、`community_valuation.csv`；日志 `03_运行记录/spark-analysis.log`、`spark-mllib-kmeans.log`、`spark-mllib-regression.log`；图表 `05_图表/图1..图5.png`；截图 `04_截图/13_hdfs_analysis_output.png`、`15_dashboard.png`、`16_mllib_kmeans.png`、`17_mllib_regression.png`、`18_dashboard_spatial.png`。
- **口径提醒**：`StandardScaler` 仅用于 KMeans 距离计算，消除元/月与元/m²/月的量纲差异；两类住房的绝对值仍不能直接比较。

## Spark MLlib 监督回归与租金智能估价

在 KMeans 无监督分群之后，增加监督学习回归模块（`01_源代码/spark_mllib_regression.py`），将无监督聚类得到的街道梯队作为监督特征（Clustering-as-a-Feature），实现对小区合理租金单价的定量预测与报价性价比评估：

- **样本与特征**：展开 4,318 条小区记录为 **4,827 条** `(小区, 物业类型, 实际租金)` 样本（覆盖 74 个街道）；输入特征仅使用推理时刻完全已知的字段（零目标泄漏）：`district`、`street`、`building_type`、`street_tier`（经 `StringIndexer` + `OneHotEncoder`）与 `village_studio_avg`（周边城中村单间均价，街道优先、区级回退），经 `VectorAssembler` 组装为特征向量。
- **训练评估（80/20 切分，`seed=42`，Spark 3.5.3 实跑日志）**：

  | 模型 | Train/Test | RMSE | MAE | R² | 选用 |
  |---|---:|---:|---:|---:|:---:|
  | **`GBTRegressor`** | 3866/961 | **21.6056** | **12.2465** | **0.6658** | **最优** |
  | `RandomForestRegressor` | 3866/961 | 22.0927 | 12.3165 | 0.6506 | — |
  | `LinearRegression` | 3866/961 | 24.4441 | 13.6393 | 0.5722 | — |

- **全量评分与线上服务**：用测试集选出的最优模型 `GBTRegressor` 在全量 4,827 条样本上重训，输出：
  - `regression_model_eval.csv`：3 个模型测试集对比指标；
  - `rent_prediction_grid.csv`：192 组 `(行政区, 街道, 物业类型)` 预测单价、实测区间与模型误差带，供 `visualization_dashboard.py` 的 `/api/predict` 接口实时调用；
  - `community_valuation.csv`：4,827 条小区残差估值与标签（±10% 阈值：合理区间 `2,091` / 高性价比 `1,550` / 溢价偏高 `1,186`）。
- **相关产物**：`03_运行记录/spark-mllib-regression.log`、`05_图表/图5_Spark回归模型评估与租金预测.png`、`04_截图/15_dashboard.png`、`04_截图/17_mllib_regression.png`。

## 重跑覆盖警告

**重跑会覆盖现有数据与日志证据。** 如果当前报告、截图和结论需要保留，请先备份以下目录：

- `02_数据/`：`cleaned_rentals.csv`、`source_manifest.csv`、行政区与街道汇总表、`district_kmeans.csv`、`kmeans_k_eval.csv`、`street_kmeans.csv` 等会被重新生成/覆盖。
- `03_运行记录/`：`kafka_pipeline_run.log`、`kafka_pipeline_run.json`（如生成）、`kafka-broker.log`（如触发 Kafka 启动）、`spark-analysis.log`、`spark-mllib-kmeans.log` 会被重写或新增。
- HDFS 上的 `/rental-project/raw`、`/rental-project/clean`、`/rental-project/analysis` 会被 `run_hdfs_spark.sh` 重新上传或覆盖。
- `/rental-project/crud/rental_records.csv` 会被 `hdfs_crud_demo.sh` 每次从 `02_数据/cleaned_rentals.csv` 重置；该脚本只写这个副本，不改 raw/clean/analysis。

本 README 只解决运行入口与路径；项目报告中的原始运行记录、截图和结论不会因本说明改变。
