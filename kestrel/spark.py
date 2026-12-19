"""One place that builds the SparkSession, so the pipeline, the app and the
ask feature all see the same configuration and the same table names."""
import os
from functools import lru_cache

from delta import configure_spark_with_delta_pip
from pyspark.sql import SparkSession

from .config import LAKE_DIR, LAYERS, BUSINESS_TZ


@lru_cache(maxsize=1)
def get_spark(app_name: str = "kestrel") -> SparkSession:
    builder = (
        SparkSession.builder.appName(app_name)
        .master(os.environ.get("KESTREL_SPARK_MASTER", "local[*]"))
        .config("spark.driver.memory", os.environ.get("KESTREL_DRIVER_MEMORY", "6g"))
        .config("spark.sql.shuffle.partitions", os.environ.get("KESTREL_SHUFFLE_PARTITIONS", "16"))
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        # All timestamps are stored as instants; this only controls display and
        # to_date(). Business day is IST, so the session renders IST.
        .config("spark.sql.session.timeZone", BUSINESS_TZ)
        .config("spark.sql.ansi.enabled", "false")
        .config("spark.ui.showConsoleProgress", "false")
        .config("spark.sql.warehouse.dir", str(LAKE_DIR / "_warehouse"))
    )
    spark = configure_spark_with_delta_pip(builder).getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    register_tables(spark)
    return spark


def register_tables(spark: SparkSession) -> None:
    """Expose every Delta table under lakehouse/<layer>/<table> as <layer>.<table>.

    Local Spark has no persistent metastore, so we re-register external tables
    on session start. This is metadata only and takes milliseconds. On
    Databricks this function disappears: Unity Catalog owns the names."""
    for layer in LAYERS:
        spark.sql(f"CREATE DATABASE IF NOT EXISTS {layer}")
        layer_dir = LAKE_DIR / layer
        if not layer_dir.exists():
            continue
        for tdir in sorted(p for p in layer_dir.iterdir() if (p / "_delta_log").exists()):
            spark.sql(f"CREATE TABLE IF NOT EXISTS {layer}.{tdir.name} USING DELTA LOCATION '{tdir}'")


def table_path(layer: str, name: str) -> str:
    return str(LAKE_DIR / layer / name)


def table_exists(layer: str, name: str) -> bool:
    return (LAKE_DIR / layer / name / "_delta_log").exists()
