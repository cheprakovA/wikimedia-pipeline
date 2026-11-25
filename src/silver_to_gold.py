import logging
from pathlib import Path

from delta import configure_spark_with_delta_pip
from delta.tables import DeltaTable
from pyspark.sql import SparkSession

from src.transformations import (aggregate_hourly_changes, aggregate_hourly_bot_activity, 
                                 aggregate_top_edited_pages, detect_activity_spikes)

from src.manifest import load_silver_version, save_silver_version
from src.s3_storage import S3Storage


def get_delta_version(spark: SparkSession, path: str) -> int:
    latest = DeltaTable.forPath(spark, path) \
        .history(1) \
        .select('version') \
        .first()[0]

    return latest


def run_pipeline(storage: S3Storage, 
                 spark: SparkSession, 
                 input_path: str, 
                 output_path: str, 
                 checkpoint_key: str) -> None:
    current_version = get_delta_version(spark, input_path)
    saved_version = load_silver_version(storage, checkpoint_key)

    if current_version == saved_version:
        gold_tables = [
            'hourly_changes',
            'hourly_bot_activity',
            'top_edited_pages',
            'activity_spikes',
        ]

        gold_exists = all(
            DeltaTable.isDeltaTable(spark, output_path + '/' + name)
            for name in gold_tables
        )

        if gold_exists:
            logging.info('silver version unchanged; skipping gold.')
            return
    
    silver_df = spark.read.format('delta').load(input_path)

    silver_df.persist()

    try:
        mart_hourly_changes = aggregate_hourly_changes(silver_df)
        mart_hourly_bot_activity = aggregate_hourly_bot_activity(silver_df)
        mart_top_edited_pages = aggregate_top_edited_pages(silver_df)
        mart_activity_spikes = detect_activity_spikes(mart_hourly_changes)

        mart_hourly_changes.write \
            .format('delta') \
            .mode('overwrite') \
            .save(f'{output_path.rstrip("/")}/hourly_changes')

        mart_hourly_bot_activity.write \
            .format('delta') \
            .mode('overwrite') \
            .save(f'{output_path.rstrip("/")}/hourly_bot_activity')

        mart_top_edited_pages.write \
            .format('delta') \
            .mode('overwrite') \
            .save(f'{output_path.rstrip("/")}/top_edited_pages')

        mart_activity_spikes.write \
            .format('delta') \
            .mode('overwrite') \
            .save(f'{output_path.rstrip("/")}/activity_spikes')

        save_silver_version(storage, checkpoint_key, current_version)

    finally:
        silver_df.unpersist()
