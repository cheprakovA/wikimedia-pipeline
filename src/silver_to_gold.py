from pathlib import Path

from delta import configure_spark_with_delta_pip
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.functions import col, date_trunc

from src.transformations import (aggregate_hourly_changes, aggregate_hourly_bot_activity, 
                                 aggregate_top_edited_pages, detect_activity_spikes)


def run_pipeline(spark: SparkSession, input_path: Path, output_dir: Path):
    silver_df = spark.read.format('delta').load(str(input_path))

    mart_hourly_changes = aggregate_hourly_changes(silver_df)
    mart_hourly_bot_activity = aggregate_hourly_bot_activity(silver_df)
    mart_top_edited_pages = aggregate_top_edited_pages(silver_df)
    mart_activity_spikes = detect_activity_spikes(mart_hourly_changes)

    mart_hourly_changes.write \
        .format('delta') \
        .mode('overwrite') \
        .save(str(output_dir / 'hourly_changes'))

    mart_hourly_bot_activity.write \
        .format('delta') \
        .mode('overwrite') \
        .save(str(output_dir / 'hourly_bot_activity'))

    mart_top_edited_pages.write \
        .format('delta') \
        .mode('overwrite') \
        .save(str(output_dir / 'top_edited_pages'))

    mart_activity_spikes.write \
        .format('delta') \
        .mode('overwrite') \
        .save(str(output_dir / 'activity_spikes'))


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

    run_pipeline(spark, Path('data/silver/recent_changes'), Path('data/gold'))

    spark.stop()


if __name__ == '__main__':
    main()