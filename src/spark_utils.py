from pyspark.sql import SparkSession

from config import DEFAULT_APP_NAME, DEFAULT_SHUFFLE_PARTITIONS


def create_spark_session(
    app_name: str = DEFAULT_APP_NAME,
    shuffle_partitions: int = DEFAULT_SHUFFLE_PARTITIONS,
    master: str = "local[*]",
) -> SparkSession:
    return (
        SparkSession.builder.appName(app_name)
        .master(master)
        .config("spark.driver.memory", "4g")
        .config("spark.executor.memory", "4g")
        .config("spark.sql.shuffle.partitions", str(shuffle_partitions))
        .config("spark.sql.adaptive.enabled", "true")
        .config("spark.sql.adaptive.coalescePartitions.enabled", "true")
        .config("spark.sql.files.maxPartitionBytes", "64m")
        .config("spark.hadoop.parquet.enable.dictionary", "false")
        .config("spark.network.timeout", "600s")
        .config("spark.executor.heartbeatInterval", "60s")
        .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
        .getOrCreate()
    )
