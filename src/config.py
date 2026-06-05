from pathlib import Path


PROJECT_ROOT = Path(__file__).resolve().parents[1]

RAW_DATA_DIR = PROJECT_ROOT / "data" / "raw"
PROCESSED_DATA_DIR = PROJECT_ROOT / "data" / "processed"
RESULT_DATA_DIR = PROJECT_ROOT / "data" / "result"
OUTPUT_DIR = PROJECT_ROOT / "output"

RAW_GLOB = str(RAW_DATA_DIR / "yellow_tripdata_*.csv")
PARQUET_PATH = str(PROCESSED_DATA_DIR / "yellow_taxi_parquet")
BENCHMARK_RAW_PATH = RAW_GLOB
BENCHMARK_PARQUET_PATH = PARQUET_PATH

DEFAULT_APP_NAME = "NYC Yellow Taxi Performance Tuning"
DEFAULT_SHUFFLE_PARTITIONS = 16

NYC_LON_MIN = -75.0
NYC_LON_MAX = -72.0
NYC_LAT_MIN = 39.0
NYC_LAT_MAX = 42.0

PAYMENT_TYPE_LABELS = {
    1: "Credit card",
    2: "Cash",
    3: "No charge",
    4: "Dispute",
    5: "Unknown",
    6: "Voided trip",
}
