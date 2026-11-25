import logging
from pathlib import Path

from delta import configure_spark_with_delta_pip
from delta.tables import DeltaTable
from pyspark.sql import SparkSession

from src.transformations import (aggregate_hourly_changes, aggregate_hourly_bot_activity, 
                                 aggregate_top_edited_pages, detect_activity_spikes)

from src.manifest import load_silver_version, save_silver_version


def get_delta_version(spark: SparkSession, path: Path) -> int:
    latest = DeltaTable.forPath(spark, str(path)) \
        .history(1) \
        .select('version') \
        .first()[0]

    return latest


def run_pipeline(spark: SparkSession, input_path: Path, 
                 output_dir: Path, checkpoint_path: Path):
    current_version = get_delta_version(spark, input_path)
    saved_version = load_silver_version(checkpoint_path)

    if current_version == saved_version:
        gold_tables = [
            'hourly_changes',
            'hourly_bot_activity',
            'top_edited_pages',
            'activity_spikes',
        ]

        gold_exists = all(
            DeltaTable.isDeltaTable(spark, str(output_dir / name))
            for name in gold_tables
        )

        if gold_exists:
            logging.info('silver version unchanged; skipping gold.')
            return
    
    silver_df = spark.read.format('delta').load(str(input_path))

    silver_df.persist()

    try:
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

        save_silver_version(checkpoint_path, current_version)

    finally:
        silver_df.unpersist()


def main():
    builder = (
        SparkSession.builder
            .appName('WikimediaPipeline')
            .master('local[2]')
            .config('spark.driver.memory', '1g')
            .config('spark.sql.shuffle.partitions', '2')
            .config('spark.sql.session.timeZone', 'UTC')
            .config('spark.sql.extensions',
                    'io.delta.sql.DeltaSparkSessionExtension')
            .config('spark.sql.catalog.spark_catalog',
                    'org.apache.spark.sql.delta.catalog.DeltaCatalog')
    )

    spark = configure_spark_with_delta_pip(builder).getOrCreate()

    run_pipeline(spark, Path('data/silver/recent_changes'), Path('data/gold'))

    spark.stop()


if __name__ == '__main__':
    main()