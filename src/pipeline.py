from pathlib import Path

from delta import configure_spark_with_delta_pip
from pyspark.sql import SparkSession

from src.collector import collect_data
from src.bronze_to_silver import run_pipeline as bronze_to_silver
from src.silver_to_gold import run_pipeline as silver_to_gold
from src.retention import cleanup_raw_files


RAW_DATA_DIR = Path('data/raw')
SILVER_DATA_DIR = Path('data/silver')
GOLD_DATA_DIR = Path('data/gold')

RAW_DATA_DIR.mkdir(parents=True, exist_ok=True)
SILVER_DATA_DIR.mkdir(parents=True, exist_ok=True)
GOLD_DATA_DIR.mkdir(parents=True, exist_ok=True)


def run():
    builder = (
        SparkSession.builder
            .appName('WikimediaPipeline')
            .master('local[2]')
            .config('spark.driver.memory', '1g')
            .config('spark.sql.shuffle.partitions', '2')
            .config('spark.sql.session.timeZone', 'UTC')
            .config("spark.sql.extensions",
                    "io.delta.sql.DeltaSparkSessionExtension")
            .config("spark.sql.catalog.spark_catalog",
                    "org.apache.spark.sql.delta.catalog.DeltaCatalog")
    )

    spark = configure_spark_with_delta_pip(builder).getOrCreate()

    try:
        collect_data()

        bronze_to_silver(spark, RAW_DATA_DIR, SILVER_DATA_DIR)

        silver_to_gold(spark, SILVER_DATA_DIR, GOLD_DATA_DIR)

        deleted_files = cleanup_raw_files(RAW_DATA_DIR)
    finally:
        spark.stop()


if __name__ == '__main__':
    run()