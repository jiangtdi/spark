from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql import types as T

from config import (
    NYC_LAT_MAX,
    NYC_LAT_MIN,
    NYC_LON_MAX,
    NYC_LON_MIN,
)


RAW_TAXI_SCHEMA = T.StructType(
    [
        T.StructField("VendorID", T.IntegerType(), True),
        T.StructField("tpep_pickup_datetime", T.StringType(), True),
        T.StructField("tpep_dropoff_datetime", T.StringType(), True),
        T.StructField("passenger_count", T.IntegerType(), True),
        T.StructField("trip_distance", T.DoubleType(), True),
        T.StructField("pickup_longitude", T.DoubleType(), True),
        T.StructField("pickup_latitude", T.DoubleType(), True),
        T.StructField("RateCodeID", T.IntegerType(), True),
        T.StructField("store_and_fwd_flag", T.StringType(), True),
        T.StructField("dropoff_longitude", T.DoubleType(), True),
        T.StructField("dropoff_latitude", T.DoubleType(), True),
        T.StructField("payment_type", T.IntegerType(), True),
        T.StructField("fare_amount", T.DoubleType(), True),
        T.StructField("extra", T.DoubleType(), True),
        T.StructField("mta_tax", T.DoubleType(), True),
        T.StructField("tip_amount", T.DoubleType(), True),
        T.StructField("tolls_amount", T.DoubleType(), True),
        T.StructField("improvement_surcharge", T.DoubleType(), True),
        T.StructField("total_amount", T.DoubleType(), True),
    ]
)


def read_raw_csv(spark, raw_path: str) -> DataFrame:
    return (
        spark.read.option("header", "true")
        .option("timestampFormat", "yyyy-MM-dd HH:mm:ss")
        .schema(RAW_TAXI_SCHEMA)
        .csv(raw_path)
    )


def clean_taxi_data(df: DataFrame) -> DataFrame:
    required_columns = [
        "VendorID",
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

    selected = df.select(*[F.col(c) for c in required_columns])

    with_types = (
        selected.withColumn("pickup_time", F.to_timestamp("tpep_pickup_datetime"))
        .withColumn("dropoff_time", F.to_timestamp("tpep_dropoff_datetime"))
        .withColumn("passenger_count", F.col("passenger_count").cast("int"))
        .withColumn("trip_distance", F.col("trip_distance").cast("double"))
        .withColumn("pickup_longitude", F.col("pickup_longitude").cast("double"))
        .withColumn("pickup_latitude", F.col("pickup_latitude").cast("double"))
        .withColumn("dropoff_longitude", F.col("dropoff_longitude").cast("double"))
        .withColumn("dropoff_latitude", F.col("dropoff_latitude").cast("double"))
        .withColumn("payment_type", F.col("payment_type").cast("int"))
        .withColumn("fare_amount", F.col("fare_amount").cast("double"))
        .withColumn("tip_amount", F.col("tip_amount").cast("double"))
        .withColumn("total_amount", F.col("total_amount").cast("double"))
    )

    cleaned = (
        with_types.dropna(
            subset=[
                "pickup_time",
                "dropoff_time",
                "passenger_count",
                "trip_distance",
                "pickup_longitude",
                "pickup_latitude",
                "dropoff_longitude",
                "dropoff_latitude",
                "payment_type",
                "total_amount",
            ]
        )
        .filter(F.col("dropoff_time") > F.col("pickup_time"))
        .filter((F.col("passenger_count") >= 1) & (F.col("passenger_count") <= 6))
        .filter((F.col("trip_distance") > 0) & (F.col("trip_distance") <= 100))
        .filter((F.col("total_amount") > 0) & (F.col("total_amount") <= 1000))
        .filter((F.col("fare_amount") >= 0) & (F.col("tip_amount") >= 0))
        .filter((F.col("pickup_longitude") >= NYC_LON_MIN) & (F.col("pickup_longitude") <= NYC_LON_MAX))
        .filter((F.col("dropoff_longitude") >= NYC_LON_MIN) & (F.col("dropoff_longitude") <= NYC_LON_MAX))
        .filter((F.col("pickup_latitude") >= NYC_LAT_MIN) & (F.col("pickup_latitude") <= NYC_LAT_MAX))
        .filter((F.col("dropoff_latitude") >= NYC_LAT_MIN) & (F.col("dropoff_latitude") <= NYC_LAT_MAX))
    )

    enriched = (
        cleaned.withColumn("pickup_date", F.to_date("pickup_time"))
        .withColumn("pickup_month", F.date_format("pickup_time", "yyyy-MM"))
        .withColumn("pickup_hour", F.hour("pickup_time"))
        .withColumn(
            "trip_duration_min",
            (F.unix_timestamp("dropoff_time") - F.unix_timestamp("pickup_time")) / 60.0,
        )
        .filter((F.col("trip_duration_min") > 0) & (F.col("trip_duration_min") <= 24 * 60))
        .withColumn("pickup_grid_lon", F.round("pickup_longitude", 2))
        .withColumn("pickup_grid_lat", F.round("pickup_latitude", 2))
        .withColumn("dropoff_grid_lon", F.round("dropoff_longitude", 2))
        .withColumn("dropoff_grid_lat", F.round("dropoff_latitude", 2))
    )

    return enriched.select(
        "VendorID",
        "pickup_time",
        "dropoff_time",
        "pickup_date",
        "pickup_month",
        "pickup_hour",
        "passenger_count",
        "trip_distance",
        "trip_duration_min",
        "pickup_longitude",
        "pickup_latitude",
        "dropoff_longitude",
        "dropoff_latitude",
        "pickup_grid_lon",
        "pickup_grid_lat",
        "dropoff_grid_lon",
        "dropoff_grid_lat",
        "payment_type",
        "fare_amount",
        "tip_amount",
        "total_amount",
    )


def write_partitioned_parquet(df: DataFrame, parquet_path: str) -> None:
    optimized_df = df.repartition(4, "pickup_month").sortWithinPartitions(
        "pickup_month",
        "pickup_date",
    )
    (
        optimized_df.write.mode("overwrite")
        .option("compression", "snappy")
        .option("parquet.enable.dictionary", "false")
        .option("maxRecordsPerFile", 1000000)
        .partitionBy("pickup_month")
        .parquet(parquet_path)
    )
