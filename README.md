# NYC Yellow Taxi 数据处理与性能调优实验

## 1. 项目目标

本项目围绕 NYC Yellow Taxi Trip Data 数据集，设计一组出租车订单统计任务，并对同一组任务进行多阶段性能调优实验。

实验要求对应关系：

| 要求 | 本项目实现 |
|---|---|
| 确定一个数据集 | NYC Yellow Taxi Trip Data，本地 `data/raw/` 下 4 个 CSV 文件 |
| 设计程序处理数据集 | 对出租车订单进行清洗、字段转换和统计分析 |
| 对程序进行性能调优 | 设计 4 个阶段逐步优化处理方式 |
| 分析优化结果 | 输出 `output/benchmark_result.csv` 和各阶段统计结果 |

## 2. 数据集

原始数据位于：

```text
data/raw/
|-- yellow_tripdata_2015-01.csv
|-- yellow_tripdata_2016-01.csv
|-- yellow_tripdata_2016-02.csv
`-- yellow_tripdata_2016-03.csv
```

程序默认使用 `yellow_tripdata_*.csv`，即以上全部 CSV 文件都会参与实验。

## 3. 处理任务

四个阶段执行完全相同的三类分析任务：

| 任务 | 输出内容 |
|---|---|
| 月份-小时订单统计 | 按月份和上车小时统计订单量、平均里程、平均金额 |
| 支付方式统计 | 按支付方式统计订单量、占比、平均金额、平均小费 |
| 距离区间统计 | 按行程距离区间统计订单量、平均金额、平均小费 |

## 4. 性能调优方案

| 阶段 | 处理方案 | 调优意义 |
|---|---|---|
| Stage 1 | Pandas 单机 CSV 分块处理 | 单机基线，不使用 Spark，避免逐行 Python 解析过慢 |
| Stage 2 | Spark CSV + 自动推断 Schema + 默认 shuffle 分区 | 引入 Spark 并行读取和分布式聚合 |
| Stage 3 | Spark CSV + 显式 Schema + 列裁剪 + 本地 shuffle 调优 | 减少 Schema 推断开销、分析字段规模和本地任务调度开销 |
| Stage 4 | Spark 分区 Parquet + Snappy 压缩 + 列裁剪 | 使用列式存储，避免重复 CSV 文本解析 |

核心对比逻辑：

```text
Pandas 单机分块处理
→ Spark 并行计算
→ Spark 程序级调优
→ 分区 Parquet 存储级调优
```

## 5. 项目结构

```text
期末大作业/
|-- data/
|   |-- raw/                         原始 CSV 数据
|   `-- processed/                   分区 Parquet 数据
|-- output/
|   |-- benchmark_result.csv         性能对比结果
|   `-- benchmark_outputs/           各阶段任务输出
|-- src/
|   |-- benchmark.py                 计时、Python 基线、结果写出
|   |-- config.py                    路径和实验配置
|   |-- main.py                      项目唯一运行入口
|   |-- preprocess.py                Spark 读取、清洗、Parquet 写入
|   |-- spark_utils.py               SparkSession 配置
|   `-- __init__.py
|-- README.md
`-- requirements.txt
```

## 6. 运行方式

在编译器中直接运行：

```text
src/main.py
```

默认模式为 `project`，执行流程为：

1. 检查 `data/processed/yellow_taxi_parquet/` 是否已经存在。
2. 如果不存在，读取全部原始 CSV，清洗后写入分区 Parquet。
3. 执行四阶段性能对比实验。
4. 保存各阶段统计结果和性能对比表。

## 7. 输出文件

性能对比结果：

```text
output/benchmark_result.csv
```

各阶段统计结果：

```text
output/benchmark_outputs/
|-- stage1_pandas_csv_chunks/
|-- stage2_spark_csv_infer_schema/
|-- stage3_spark_csv_tuned/
`-- stage4_partitioned_parquet/
```

每个阶段包含：

```text
monthly_hourly_trip_count
payment_type_stat
distance_band_stat
```

## 8. 结果分析方法

查看 `output/benchmark_result.csv`，重点关注：

| 字段 | 含义 |
|---|---|
| elapsed_seconds | 当前阶段总耗时 |
| improvement_vs_previous_percent | 相比上一阶段的提升比例 |
| improvement_vs_baseline_percent | 相比 Python 基线的累计提升比例 |
| conclusion | 当前阶段的优化结论 |

分析时应区分：

```text
计算框架优化：Pandas 单机分块 → Spark 并行
读取策略优化：自动推断 Schema → 显式 Schema
计算过程优化：全字段处理 → 分析字段列裁剪
存储格式优化：CSV 文本读取 → Parquet 列式读取
```

最终报告应以实际运行生成的 `benchmark_result.csv` 为准。

## 9. 当前实验结果

当前运行结果基于全部 4 个原始 CSV 文件，原始文件总大小约 7.39 GB。四个阶段均完成相同的三类统计任务，清洗后有效订单总数一致，为 46,204,866 条。

| 阶段 | 方案 | 耗时 | 相比上一阶段 | 相比基线 |
|---|---|---:|---:|---:|
| Stage 1 | Pandas 单机分块 CSV | 1570.14 秒 | 0 | 0 |
| Stage 2 | Spark CSV 自动推断 Schema | 896.55 秒 | 42.90% | 42.90% |
| Stage 3 | Spark CSV 显式 Schema + 列裁剪 + shuffle 调优 | 303.10 秒 | 66.19% | 80.70% |
| Stage 4 | Spark 分区 Parquet + 列裁剪 | 12.46 秒 | 95.89% | 99.21% |

结果说明：

```text
当前结果中，Stage 2 引入 Spark 后快于 Pandas 单机基线，但仍存在 CSV 文本解析、自动推断 Schema 和本地调度开销。
Stage 3 通过显式 Schema、列裁剪和本地 shuffle 调优，将总耗时降至 303.10 秒，相比基线累计提升 80.70%。
Stage 4 读取清洗后的分区 Parquet 数据执行相同统计任务，将总耗时进一步降至 12.46 秒，相比基线累计提升 99.21%。
需要注意：Stage 4 的计时口径是 Parquet 数据已准备完成后的统计任务耗时，不包含首次从原始 CSV 清洗并生成 Parquet 的一次性预处理成本。
```
