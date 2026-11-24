from delta import configure_spark_with_delta_pip
from pyspark.sql import SparkSession
from pathlib import Path

from pyspark.sql.functions import col, count

from src.transformations import transform_bronze_to_silver


def run_pipeline(spark: SparkSession, input_path: Path, output_path: Path):
    bronze_df = spark.read.json(str(input_path))
    silver_df = transform_bronze_to_silver(bronze_df)

    silver_df.write \
        .format('delta') \
        .mode('overwrite') \
        .save(str(output_path))


def main():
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

    run_pipeline(spark, Path('data/raw/events_extended.jsonl'), Path('data/silver/recent_changes'))

    spark.stop()


if __name__ == '__main__':
    main()