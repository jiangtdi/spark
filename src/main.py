import argparse
from pathlib import Path

from pyspark.sql import functions as F

from benchmark import (
    improvement_percent,
    measure_seconds,
    pandas_csv_task,
    stage_output_path,
    write_benchmark_csv,
    write_task_benchmark_csv,
    write_task_output,
)
from config import (
    BENCHMARK_PARQUET_PATH,
    BENCHMARK_RAW_PATH,
    DEFAULT_SHUFFLE_PARTITIONS,
    OUTPUT_DIR,
)
from preprocess import clean_taxi_data, read_raw_csv, write_partitioned_parquet
from spark_utils import create_spark_session


BENCHMARK_COLUMNS = [
    "pickup_month",
    "pickup_hour",
    "trip_distance",
    "payment_type",
    "tip_amount",
    "total_amount",
]

BENCHMARK_TASKS = [
    (
        1,
        "monthly_hourly_trip_count",
        "Monthly and hourly trip count, average distance and average amount.",
    ),
    (
        2,
        "payment_type_stat",
        "Trip count, percentage, average amount and average tip by payment type.",
    ),
    (
        3,
        "distance_band_stat",
        "Trip count, average amount and average tip by distance band.",
    ),
]


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="NYC Yellow Taxi performance tuning experiment."
    )
    parser.add_argument(
        "--mode",
        choices=["project", "preprocess", "benchmark"],
        default="project",
        help="Default project mode prepares Parquet if needed, then runs the benchmark.",
    )
    parser.add_argument("--raw-path", default=BENCHMARK_RAW_PATH)
    parser.add_argument("--parquet-path", default=BENCHMARK_PARQUET_PATH)
    parser.add_argument("--output-dir", default=str(OUTPUT_DIR))
    parser.add_argument("--shuffle-partitions", type=int, default=DEFAULT_SHUFFLE_PARTITIONS)
    parser.add_argument("--pandas-chunksize", type=int, default=500000)
    parser.add_argument("--master", default="local[4]")
    return parser.parse_args()


def load_clean_raw(spark, raw_path: str):
    return clean_taxi_data(read_raw_csv(spark, raw_path))


def load_clean_raw_with_inferred_schema(spark, raw_path: str):
    raw_df = (
        spark.read.option("header", "true")
        .option("inferSchema", "true")
        .option("timestampFormat", "yyyy-MM-dd HH:mm:ss")
        .csv(raw_path)
    )
    return clean_taxi_data(raw_df)


def select_benchmark_columns(df):
    return df.select(*BENCHMARK_COLUMNS)


def ensure_parquet_dataset(spark, raw_path: str, parquet_path: str) -> None:
    path = Path(parquet_path)
    has_success = (path / "_SUCCESS").exists()
    has_partitions = path.exists() and any(path.glob("pickup_month=*"))
    if has_success and has_partitions:
        print(f"Parquet dataset exists: {parquet_path}")
        return

    clean_df = load_clean_raw(spark, raw_path)
    measure_seconds(
        "prepare_partitioned_parquet",
        lambda: write_partitioned_parquet(clean_df, parquet_path),
    )


def _distance_band_expr():
    return (
        F.when(F.col("trip_distance") < 1, "0-1 mile")
        .when(F.col("trip_distance") < 3, "1-3 miles")
        .when(F.col("trip_distance") < 5, "3-5 miles")
        .when(F.col("trip_distance") < 10, "5-10 miles")
        .otherwise("10+ miles")
    )


def _write_spark_output(df, output_dir: str, stage_name: str, task_name: str) -> None:
    output_path = str(Path(output_dir) / "benchmark_outputs" / stage_name / task_name)
    df.coalesce(1).write.mode("overwrite").option("header", "true").csv(output_path)


def build_spark_task_result(df, task_name: str):
    if task_name == "monthly_hourly_trip_count":
        return (
            df.groupBy("pickup_month", "pickup_hour")
            .agg(
                F.count("*").alias("trip_count"),
                F.round(F.avg("trip_distance"), 2).alias("avg_distance"),
                F.round(F.avg("total_amount"), 2).alias("avg_total_amount"),
            )
            .orderBy("pickup_month", "pickup_hour")
        )

    if task_name == "payment_type_stat":
        payment_base = (
            df.groupBy("payment_type")
            .agg(
                F.count("*").alias("trip_count"),
                F.round(F.avg("total_amount"), 2).alias("avg_total_amount"),
                F.round(F.avg("tip_amount"), 2).alias("avg_tip_amount"),
            )
        )
        total_count = df.count()
        return (
            payment_base.withColumn(
                "percentage",
                F.round(F.col("trip_count") * F.lit(100.0) / F.lit(total_count), 2),
            )
            .select(
                "payment_type",
                "trip_count",
                "percentage",
                "avg_total_amount",
                "avg_tip_amount",
            )
            .orderBy(F.col("trip_count").desc())
        )

    if task_name == "distance_band_stat":
        return (
            df.withColumn("distance_band", _distance_band_expr())
            .groupBy("distance_band")
            .agg(
                F.count("*").alias("trip_count"),
                F.round(F.avg("total_amount"), 2).alias("avg_total_amount"),
                F.round(F.avg("tip_amount"), 2).alias("avg_tip_amount"),
            )
            .orderBy(F.col("trip_count").desc())
        )

    raise ValueError(f"Unsupported Spark benchmark task: {task_name}")


def run_spark_benchmark_task(df, output_dir: str, stage_name: str, task_name: str) -> None:
    result = build_spark_task_result(df, task_name)
    _write_spark_output(result, output_dir, stage_name, task_name)


def add_benchmark_row(rows, order, name, workload, optimization, path, elapsed, baseline, previous, output_dir, conclusion):
    rows.append(
        {
            "stage_order": order,
            "experiment": name,
            "workload": workload,
            "optimization": optimization,
            "data_path": path,
            "elapsed_seconds": round(elapsed, 2),
            "improvement_vs_previous_percent": 0 if previous is None else improvement_percent(previous, elapsed),
            "improvement_vs_baseline_percent": 0 if baseline is None else improvement_percent(baseline, elapsed),
            "output_path": stage_output_path(output_dir, name),
            "conclusion": conclusion,
        }
    )


def add_task_benchmark_row(
    rows,
    stage_order,
    stage_name,
    task_order,
    task_name,
    task_description,
    elapsed,
    baseline,
    previous,
    output_dir,
):
    rows.append(
        {
            "stage_order": stage_order,
            "experiment": stage_name,
            "task_order": task_order,
            "task_name": task_name,
            "task_description": task_description,
            "elapsed_seconds": round(elapsed, 2),
            "improvement_vs_previous_stage_percent": 0 if previous is None else improvement_percent(previous, elapsed),
            "improvement_vs_stage1_percent": 0 if baseline is None else improvement_percent(baseline, elapsed),
            "output_path": str(Path(output_dir) / "benchmark_outputs" / stage_name / task_name),
        }
    )


def run_pandas_stage(stage_name: str, args, task_rows: list) -> float:
    stage_elapsed = 0.0
    for task_order, task_name, task_description in BENCHMARK_TASKS:
        _, elapsed, result = measure_seconds(
            f"{stage_name}_{task_name}",
            lambda task_name=task_name: pandas_csv_task(args.raw_path, task_name, args.pandas_chunksize),
        )
        write_task_output(stage_name, task_name, result, args.output_dir)
        stage_elapsed += elapsed
        add_task_benchmark_row(
            task_rows,
            1,
            stage_name,
            task_order,
            task_name,
            task_description,
            elapsed,
            elapsed,
            None,
            args.output_dir,
        )
    return stage_elapsed


def run_spark_stage(stage_order: int, stage_name: str, source_factory, args, task_rows: list, baseline_times: dict, previous_times: dict) -> float:
    stage_elapsed = 0.0
    current_times = {}
    for task_order, task_name, task_description in BENCHMARK_TASKS:
        _, elapsed, _ = measure_seconds(
            f"{stage_name}_{task_name}",
            lambda task_name=task_name: run_spark_benchmark_task(
                source_factory(),
                args.output_dir,
                stage_name,
                task_name,
            ),
        )
        stage_elapsed += elapsed
        current_times[task_name] = elapsed
        add_task_benchmark_row(
            task_rows,
            stage_order,
            stage_name,
            task_order,
            task_name,
            task_description,
            elapsed,
            baseline_times.get(task_name),
            previous_times.get(task_name),
            args.output_dir,
        )
    return stage_elapsed, current_times


def benchmark_stage(spark, args) -> None:
    rows = []
    task_rows = []
    workload = "three tasks measured separately: monthly hourly trips, payment type statistics, distance band statistics"

    python_name = "stage1_pandas_csv_chunks"
    python_time = run_pandas_stage(python_name, args, task_rows)
    baseline_task_times = {
        row["task_name"]: row["elapsed_seconds"]
        for row in task_rows
        if row["experiment"] == python_name
    }
    previous_task_times = baseline_task_times
    add_benchmark_row(
        rows,
        1,
        python_name,
        workload,
        "Single-machine Pandas chunked CSV processing with vectorized filtering and aggregation.",
        args.raw_path,
        python_time,
        python_time,
        None,
        args.output_dir,
        "Single-machine baseline without Spark distributed execution.",
    )

    spark.conf.set("spark.sql.shuffle.partitions", "200")
    infer_name = "stage2_spark_csv_infer_schema"
    infer_time, previous_task_times = run_spark_stage(
        2,
        infer_name,
        lambda: load_clean_raw_with_inferred_schema(spark, args.raw_path),
        args,
        task_rows,
        baseline_task_times,
        previous_task_times,
    )
    add_benchmark_row(
        rows,
        2,
        infer_name,
        workload,
        "Spark DataFrame parallel processing with CSV schema inference.",
        args.raw_path,
        infer_time,
        python_time,
        python_time,
        args.output_dir,
        "Introduces Spark parallel scan and distributed aggregation with default shuffle settings.",
    )

    spark.conf.set("spark.sql.shuffle.partitions", str(args.shuffle_partitions))
    explicit_name = "stage3_spark_csv_tuned"
    explicit_time, previous_task_times = run_spark_stage(
        3,
        explicit_name,
        lambda: select_benchmark_columns(load_clean_raw(spark, args.raw_path)),
        args,
        task_rows,
        baseline_task_times,
        previous_task_times,
    )
    add_benchmark_row(
        rows,
        3,
        explicit_name,
        workload,
        "Spark CSV with explicit schema, early column pruning and tuned shuffle partitions.",
        args.raw_path,
        explicit_time,
        python_time,
        infer_time,
        args.output_dir,
        "Avoids schema inference and reduces columns entering the analysis workload.",
    )

    parquet_name = "stage4_partitioned_parquet"
    parquet_time, previous_task_times = run_spark_stage(
        4,
        parquet_name,
        lambda: select_benchmark_columns(spark.read.parquet(args.parquet_path)),
        args,
        task_rows,
        baseline_task_times,
        previous_task_times,
    )
    add_benchmark_row(
        rows,
        4,
        parquet_name,
        workload,
        "Spark reads partitioned Snappy Parquet with column pruning.",
        args.parquet_path,
        parquet_time,
        python_time,
        explicit_time,
        args.output_dir,
        "Uses optimized columnar storage and avoids repeated CSV parsing.",
    )

    output_file = str(Path(args.output_dir) / "benchmark_result.csv")
    write_benchmark_csv(rows, output_file)
    print(f"Benchmark result saved to: {output_file}")
    task_output_file = str(Path(args.output_dir) / "task_benchmark_result.csv")
    write_task_benchmark_csv(task_rows, task_output_file)
    print(f"Task benchmark result saved to: {task_output_file}")


def main() -> None:
    args = parse_args()
    spark = create_spark_session(
        shuffle_partitions=args.shuffle_partitions,
        master=args.master,
    )
    spark.sparkContext.setLogLevel("WARN")

    try:
        if args.mode in ["project", "preprocess"]:
            ensure_parquet_dataset(spark, args.raw_path, args.parquet_path)
        if args.mode in ["project", "benchmark"]:
            benchmark_stage(spark, args)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
