from pyspark.sql import DataFrame, Window
from pyspark.sql.functions import (asc, avg, coalesce, col, 
                                   count, date_trunc, 
                                   desc, from_unixtime, lit, 
                                   trim, when, sum, row_number)


def transform_bronze_to_silver(bronze_df: DataFrame) -> DataFrame:
    silver_df = (
        bronze_df
            .select(col('wiki'), 
                    col('id'), 
                    col('title'), 
                    col('type'), 
                    col('bot'), 
                    from_unixtime(col('timestamp')).cast('timestamp').alias('event_timestamp'))
            .filter(col('wiki').isNotNull()
                    & col('id').isNotNull()
                    & col('event_timestamp').isNotNull()
                    & col('type').isNotNull()
                    & col('title').isNotNull() 
                    & (trim(col('title')) != '')
                    & (trim(col('wiki')) != '')
                    & (trim(col('type')) != ''))
            .dropDuplicates(['wiki', 'id'])
    )

    return silver_df


def aggregate_hourly_changes(silver_df: DataFrame) -> DataFrame:
    aggregated = silver_df \
        .select(date_trunc('hour', col('event_timestamp')).alias('hour'),
                col('wiki')) \
        .groupBy(col('hour'), col('wiki')) \
        .agg(count('*').alias('event_count'))

    return aggregated


def aggregate_hourly_bot_activity(silver_df: DataFrame) -> DataFrame:
    aggregated = silver_df \
        .select(
            date_trunc('hour', col('event_timestamp')).alias('hour'),
            col('wiki'),
            when(col('bot') == True, 1).otherwise(0).alias('is_bot')
        ) \
        .groupBy(col('hour'), col('wiki')) \
        .agg(
            count('*').alias('event_count'),
            sum('is_bot').alias('bot_count'),
            (col('bot_count') / col('event_count')).alias('bot_ratio')
        )

    return aggregated


def aggregate_top_edited_pages(silver_df: DataFrame, top_n: int = 10) -> DataFrame:
    window = Window \
        .partitionBy('wiki') \
        .orderBy(desc('edit_count'), asc('title'))
    
    aggregated = silver_df \
        .where(col('type') == 'edit') \
        .groupBy(col('wiki'), col('title')) \
        .agg(count('*').alias('edit_count')) \
        .withColumn('rank', row_number().over(window)) \
        .where(col('rank') <= top_n)
    
    return aggregated


def detect_activity_spikes(hourly_df: DataFrame, 
                           history_size: int = 3) -> DataFrame:
    window = Window \
        .partitionBy(col('wiki')) \
        .orderBy(col('hour')) \
        .rowsBetween(-history_size, -1)

    aggregated = hourly_df \
        .withColumn('avg_previous', avg('event_count').over(window)) \
        .withColumn(
            'is_spike', 
            coalesce(
                col('event_count') > 2 * col('avg_previous'), 
                lit(False)
            )
        )

    return aggregated
        
