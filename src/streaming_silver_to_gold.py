from datetime import datetime
import logging
from typing import Callable

from delta import DeltaTable
from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql.functions import (asc, avg, coalesce, desc, lit, 
                                   row_number, sum, col, count, when, window)

from src.s3_storage import S3Storage
from src.manifest import (get_delta_version, 
                          load_source_version, 
                          save_source_version)
from src.retention import is_source_fully_consumed


def run_batch_mart(
    spark: SparkSession,
    storage: S3Storage,
    input_path: str,
    output_path: str,
    checkpoint_key: str,
    transformation_function: Callable[..., None],
    **kwargs
) -> None:
    current_version = get_delta_version(spark, input_path)
    saved_version, params = (
        load_source_version(storage, checkpoint_key) or (None, {})
    )

    if (current_version == saved_version 
            and kwargs == params
            and DeltaTable.isDeltaTable(spark, output_path)):

        logging.info('source version and parameters unchanged; '
                     f'skipping {output_path} calculation')
        return
    
    transformation_function(spark, input_path, output_path, **kwargs)
    save_source_version(storage, checkpoint_key, current_version, **kwargs)


def process_batch(batch_df: DataFrame, 
                  batch_id: int,
                  spark: SparkSession, 
                  output_path: str,
                  merge_condition: str) -> None:
    batch_df.persist()

    try:
        if batch_df.isEmpty():
            return
        
        is_delta = DeltaTable.isDeltaTable(spark, output_path)

        if is_delta:
            delta_table = DeltaTable.forPath(spark, output_path)
            delta_table.alias('old_data') \
                .merge(batch_df.alias('new_data'), merge_condition) \
                .whenMatchedUpdateAll() \
                .whenNotMatchedInsertAll() \
                .execute()
        else:
            batch_df.write \
                .format('delta') \
                .save(output_path)
    finally:
        batch_df.unpersist()


def aggregate_hourly_changes(silver_df: DataFrame) -> DataFrame:
    return silver_df \
        .groupBy(window('event_timestamp', '1 hour'), col('wiki')) \
        .agg(count('*').alias('event_count'))


def aggregate_hourly_bot_activity(silver_df: DataFrame) -> DataFrame:
    return silver_df \
        .withColumn('is_bot', when(col('bot') == True, 1).otherwise(0)) \
        .groupBy(window('event_timestamp', '1 hour'), col('wiki')) \
        .agg(
            count('*').alias('event_count'),
            sum('is_bot').alias('bot_count')
        ) \
        .withColumn('bot_ratio', col('bot_count') / col('event_count'))


def aggregate_page_edit_counts(silver_df: DataFrame):    
    aggregated = silver_df \
        .where(col('type') == 'edit') \
        .groupBy(
            window('event_timestamp', '1 hour'), 
            col('wiki'), 
            col('title')
        ) \
        .agg(count('*').alias('edit_count')) \
    
    return aggregated


def rank_top_edited_pages(spark: SparkSession, 
                          input_path: str,
                          output_path: str, 
                          top_n: int = 10) -> None:
    window = Window \
        .partitionBy('wiki', 'window') \
        .orderBy(desc('edit_count'), asc('title'))
    
    df = spark.read \
        .format('delta') \
        .load(input_path) \
        .withColumn('rank', row_number().over(window)) \
        .where(col('rank') <= top_n)

    df.write \
        .format('delta') \
        .mode('overwrite') \
        .save(output_path)


def detect_activity_spikes(spark: SparkSession, 
                           input_path: str,
                           output_path: str,
                           history_size: int = 3) -> None:
    window = Window \
        .partitionBy('wiki') \
        .orderBy('window.start') \
        .rowsBetween(-history_size, -1)

    df = spark.read \
        .format('delta') \
        .load(input_path) \
        .withColumn('avg_previous', avg('event_count').over(window)) \
        .withColumn(
            'is_spike', 
            coalesce(
                col('event_count') > 2 * col('avg_previous'), 
                lit(False)
            )
        )

    df.write \
        .format('delta') \
        .mode('overwrite') \
        .save(output_path)


def run_pipeline(spark: SparkSession, 
                 checkpoint_path: str, 
                 silver_path: str, 
                 gold_path: str,
                 aggregation_function: Callable[[DataFrame], DataFrame],
                 merge_condition: str) -> tuple[datetime | None, bool]:
    '''
    Run the streaming pipeline from silver to gold.
    '''

    silver_df = spark.readStream \
        .format('delta') \
        .option('skipChangeCommits', 'true') \
        .load(silver_path) \
        .withWatermark('event_timestamp', '10 minutes')

    aggregated = aggregation_function(silver_df)

    query = aggregated.writeStream \
        .foreachBatch(
            lambda batch_df, batch_id: process_batch(
                batch_df, batch_id, spark, gold_path, merge_condition
            )
        ) \
        .outputMode('update') \
        .trigger(availableNow=True) \
        .option('checkpointLocation', checkpoint_path) \
        .start()

    query.awaitTermination()

    fully_consumed = is_source_fully_consumed(
        spark=spark,
        query=query,
        source_path=silver_path,
        checkpoint_path=checkpoint_path
    )

    progress = query.lastProgress

    if progress is None:
        return None, fully_consumed

    watermark = progress.get('eventTime', {}).get('watermark')

    if watermark is None:
        return None, fully_consumed
    
    return datetime.fromisoformat(watermark), fully_consumed
