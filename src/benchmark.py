import csv
import glob
import math
import time
from pathlib import Path
from typing import Callable, Dict, Iterable, Iterator, List, Tuple

import pandas as pd

from config import NYC_LAT_MAX, NYC_LAT_MIN, NYC_LON_MAX, NYC_LON_MIN


def measure_seconds(name: str, func: Callable[[], object]) -> Tuple[str, float, object]:
    start = time.perf_counter()
    result = func()
    elapsed = time.perf_counter() - start
    print(f"{name}: {elapsed:.2f} seconds")
    return name, elapsed, result


def write_benchmark_csv(rows: Iterable[dict], output_file: str) -> None:
    rows = list(rows)
    Path(output_file).parent.mkdir(parents=True, exist_ok=True)
    fieldnames = [
        "stage_order",
        "experiment",
        "workload",
        "optimization",
        "data_path",
        "elapsed_seconds",
        "improvement_vs_previous_percent",
        "improvement_vs_baseline_percent",
        "output_path",
        "conclusion",
    ]
    with open(output_file, "w", newline="", encoding="utf-8-sig") as f:
        writer = csv.DictWriter(f, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(rows)


def write_task_benchmark_csv(rows: Iterable[dict], output_file: str) -> None:
    rows = list(rows)
    Path(output_file).parent.mkdir(parents=True, exist_ok=True)
    fieldnames = [
        "stage_order",
        "experiment",
        "task_order",
        "task_name",
        "task_description",
        "elapsed_seconds",
        "improvement_vs_previous_stage_percent",
        "improvement_vs_stage1_percent",
        "output_path",
    ]
    with open(output_file, "w", newline="", encoding="utf-8-sig") as f:
        writer = csv.DictWriter(f, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(rows)


def improvement_percent(before: float, after: float) -> float:
    if before <= 0:
        return 0.0
    return round((before - after) / before * 100, 2)


def _iter_csv_files(raw_path: str):
    if any(ch in raw_path for ch in "*?[]"):
        for path in sorted(glob.glob(raw_path)):
            yield Path(path)
        return

    path = Path(raw_path)
    if path.is_dir():
        yield from sorted(path.glob("*.csv"))
    else:
        yield path


def _round_avg(total: float, count: int) -> float:
    return round(total / count, 2) if count else 0.0


def _merge_stat(stats: Dict[object, Dict[str, float]], key: object, count: int, total_amount: float, tip_amount: float, distance: float) -> None:
    item = stats.setdefault(key, {"count": 0, "total_amount": 0.0, "tip_amount": 0.0, "distance": 0.0})
    item["count"] += int(count)
    item["total_amount"] += float(total_amount)
    item["tip_amount"] += float(tip_amount)
    item["distance"] += float(distance)


def _iter_clean_pandas_chunks(raw_path: str, chunksize: int = 500000) -> Iterator[pd.DataFrame]:
    usecols = [
        "tpep_pickup_datetime",
        "tpep_dropoff_datetime",
        "passenger_count",
        "trip_distance",
        "pickup_longitude",
        "pickup_latitude",
        "dropoff_longitude",
        "dropoff_latitude",
        "payment_type",
        "fare_amount",
        "tip_amount",
        "total_amount",
    ]
    numeric_cols = [
        "passenger_count",
        "trip_distance",
        "pickup_longitude",
        "pickup_latitude",
        "dropoff_longitude",
        "dropoff_latitude",
        "payment_type",
        "fare_amount",
        "tip_amount",
        "total_amount",
    ]

    for csv_file in _iter_csv_files(raw_path):
        print(f"Stage 1 Pandas processing: {csv_file.name}")
        chunks = pd.read_csv(csv_file, usecols=usecols, chunksize=chunksize, encoding="utf-8-sig")
        for chunk in chunks:
            for col in numeric_cols:
                chunk[col] = pd.to_numeric(chunk[col], errors="coerce")

            pickup_time = pd.to_datetime(chunk["tpep_pickup_datetime"], errors="coerce")
            dropoff_time = pd.to_datetime(chunk["tpep_dropoff_datetime"], errors="coerce")
            trip_duration_min = (dropoff_time - pickup_time).dt.total_seconds() / 60.0

            mask = (
                pickup_time.notna()
                & dropoff_time.notna()
                & (trip_duration_min > 0)
                & (trip_duration_min <= 24 * 60)
                & (chunk["passenger_count"] >= 1)
                & (chunk["passenger_count"] <= 6)
                & (chunk["trip_distance"] > 0)
                & (chunk["trip_distance"] <= 100)
                & (chunk["total_amount"] > 0)
                & (chunk["total_amount"] <= 1000)
                & (chunk["fare_amount"] >= 0)
                & (chunk["tip_amount"] >= 0)
                & (chunk["pickup_longitude"] >= NYC_LON_MIN)
                & (chunk["pickup_longitude"] <= NYC_LON_MAX)
                & (chunk["dropoff_longitude"] >= NYC_LON_MIN)
                & (chunk["dropoff_longitude"] <= NYC_LON_MAX)
                & (chunk["pickup_latitude"] >= NYC_LAT_MIN)
                & (chunk["pickup_latitude"] <= NYC_LAT_MAX)
                & (chunk["dropoff_latitude"] >= NYC_LAT_MIN)
                & (chunk["dropoff_latitude"] <= NYC_LAT_MAX)
            )

            data = chunk.loc[mask, ["payment_type", "trip_distance", "tip_amount", "total_amount"]].copy()
            if data.empty:
                continue

            data["pickup_month"] = pickup_time.loc[mask].dt.strftime("%Y-%m")
            data["pickup_hour"] = pickup_time.loc[mask].dt.hour

            yield data


def _finalize_monthly_hourly(monthly_hour_stats: Dict[Tuple[str, int], Dict[str, float]]) -> List[dict]:
    return [
        {
            "pickup_month": key[0],
            "pickup_hour": key[1],
            "trip_count": int(item["count"]),
            "avg_distance": _round_avg(item["distance"], int(item["count"])),
            "avg_total_amount": _round_avg(item["total_amount"], int(item["count"])),
        }
        for key, item in sorted(monthly_hour_stats.items())
    ]


def _finalize_payment_type(payment_stats: Dict[int, Dict[str, float]]) -> List[dict]:
    total_count = sum(int(item["count"]) for item in payment_stats.values())
    return [
        {
            "payment_type": payment_type,
            "trip_count": int(item["count"]),
            "percentage": round(int(item["count"]) * 100.0 / total_count, 2) if total_count else 0.0,
            "avg_total_amount": _round_avg(item["total_amount"], int(item["count"])),
            "avg_tip_amount": _round_avg(item["tip_amount"], int(item["count"])),
        }
        for payment_type, item in sorted(payment_stats.items(), key=lambda x: x[1]["count"], reverse=True)
    ]


def _finalize_distance_band(distance_stats: Dict[str, Dict[str, float]]) -> List[dict]:
    return [
        {
            "distance_band": distance_band,
            "trip_count": int(item["count"]),
            "avg_total_amount": _round_avg(item["total_amount"], int(item["count"])),
            "avg_tip_amount": _round_avg(item["tip_amount"], int(item["count"])),
        }
        for distance_band, item in sorted(distance_stats.items(), key=lambda x: x[1]["count"], reverse=True)
    ]


def pandas_csv_task(raw_path: str, task_name: str, chunksize: int = 500000) -> List[dict]:
    """Run one benchmark task over raw CSV files with Pandas chunk processing."""
    monthly_hour_stats: Dict[Tuple[str, int], Dict[str, float]] = {}
    payment_stats: Dict[int, Dict[str, float]] = {}
    distance_stats: Dict[str, Dict[str, float]] = {}

    for data in _iter_clean_pandas_chunks(raw_path, chunksize):
        if task_name == "monthly_hourly_trip_count":
            monthly_group = data.groupby(["pickup_month", "pickup_hour"], observed=True).agg(
                count=("total_amount", "size"),
                total_amount=("total_amount", "sum"),
                tip_amount=("tip_amount", "sum"),
                distance=("trip_distance", "sum"),
            )
            for key, row in monthly_group.iterrows():
                _merge_stat(monthly_hour_stats, key, row["count"], row["total_amount"], row["tip_amount"], row["distance"])
        elif task_name == "payment_type_stat":
            payment_group = data.groupby("payment_type", observed=True).agg(
                count=("total_amount", "size"),
                total_amount=("total_amount", "sum"),
                tip_amount=("tip_amount", "sum"),
                distance=("trip_distance", "sum"),
            )
            for key, row in payment_group.iterrows():
                _merge_stat(payment_stats, int(key), row["count"], row["total_amount"], row["tip_amount"], row["distance"])
        elif task_name == "distance_band_stat":
            data["distance_band"] = pd.cut(
                data["trip_distance"],
                bins=[0, 1, 3, 5, 10, math.inf],
                labels=["0-1 mile", "1-3 miles", "3-5 miles", "5-10 miles", "10+ miles"],
                right=False,
            ).astype(str)

            distance_group = data.groupby("distance_band", observed=True).agg(
                count=("total_amount", "size"),
                total_amount=("total_amount", "sum"),
                tip_amount=("tip_amount", "sum"),
                distance=("trip_distance", "sum"),
            )
            for key, row in distance_group.iterrows():
                _merge_stat(distance_stats, str(key), row["count"], row["total_amount"], row["tip_amount"], row["distance"])
        else:
            raise ValueError(f"Unsupported Pandas benchmark task: {task_name}")

    if task_name == "monthly_hourly_trip_count":
        return _finalize_monthly_hourly(monthly_hour_stats)
    if task_name == "payment_type_stat":
        return _finalize_payment_type(payment_stats)
    if task_name == "distance_band_stat":
        return _finalize_distance_band(distance_stats)
    raise ValueError(f"Unsupported Pandas benchmark task: {task_name}")


def write_task_output(stage_name: str, task_name: str, rows: List[dict], output_dir: str) -> None:
    stage_dir = Path(output_dir) / "benchmark_outputs" / stage_name
    stage_dir.mkdir(parents=True, exist_ok=True)
    if not rows:
        return
    output_file = stage_dir / f"{task_name}.csv"
    with open(output_file, "w", newline="", encoding="utf-8-sig") as f:
        writer = csv.DictWriter(f, fieldnames=list(rows[0].keys()))
        writer.writeheader()
        writer.writerows(rows)


def stage_output_path(output_dir: str, stage_name: str) -> str:
    return str(Path(output_dir) / "benchmark_outputs" / stage_name)
