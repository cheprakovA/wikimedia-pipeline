from datetime import datetime, timedelta

from pyspark.sql import DataFrame, Window
from pyspark.sql.functions import (
    asc,
    avg,
    coalesce,
    col,
    count,
    date_trunc,
    desc,
    from_unixtime,
    lit,
    row_number,
    sum,
    trim,
    try_divide,
    when,
    window,
)


def transform_bronze_to_silver(bronze_df: DataFrame) -> DataFrame:
    return (
        bronze_df.select(
            col('wiki'),
            col('id'),
            col('title'),
            col('type'),
            col('bot'),
            from_unixtime(col('timestamp')).cast('timestamp').alias('event_timestamp'),
        )
        .filter(
            col('wiki').isNotNull()
            & col('id').isNotNull()
            & col('event_timestamp').isNotNull()
            & col('type').isNotNull()
            & col('title').isNotNull()
            & (trim(col('title')) != '')
            & (trim(col('wiki')) != '')
            & (trim(col('type')) != '')
        )
        .dropDuplicates(['wiki', 'id'])
    )


def aggregate_hourly_changes(silver_df: DataFrame) -> DataFrame:
    return (
        silver_df.select(date_trunc('hour', col('event_timestamp')).alias('hour'), col('wiki'))
        .groupBy(col('hour'), col('wiki'))
        .agg(count('*').alias('event_count'))
    )


def aggregate_hourly_bot_activity(silver_df: DataFrame) -> DataFrame:
    return (
        silver_df.select(
            date_trunc('hour', col('event_timestamp')).alias('hour'),
            col('wiki'),
            when(col('bot'), 1).otherwise(0).alias('is_bot'),
        )
        .groupBy(col('hour'), col('wiki'))
        .agg(count('*').alias('event_count'), sum('is_bot').alias('bot_count'))
        .withColumn('bot_ratio', col('bot_count') / col('event_count'))
    )


def aggregate_page_edit_counts(silver_df: DataFrame) -> DataFrame:
    return (
        silver_df.where(col('type') == 'edit')
        .groupBy(
            date_trunc('hour', col('event_timestamp')).alias('hour'), col('wiki'), col('title')
        )
        .agg(count('*').alias('edit_count'))
    )


def aggregate_top_edited_pages(silver_df: DataFrame, top_n: int = 10) -> DataFrame:
    window = Window.partitionBy('wiki').orderBy(desc('edit_count'), asc('title'))

    return (
        silver_df.where(col('type') == 'edit')
        .groupBy(col('wiki'), col('title'))
        .agg(count('*').alias('edit_count'))
        .withColumn('rank', row_number().over(window))
        .where(col('rank') <= top_n)
    )


def aggregate_hourly_changes_streaming(silver_df: DataFrame) -> DataFrame:
    return silver_df.groupBy(window('event_timestamp', '1 hour'), col('wiki')).agg(
        count('*').alias('event_count')
    )


def aggregate_hourly_bot_activity_streaming(silver_df: DataFrame) -> DataFrame:
    return (
        silver_df.withColumn('is_bot', when(col('bot'), 1).otherwise(0))
        .groupBy(window('event_timestamp', '1 hour'), col('wiki'))
        .agg(count('*').alias('event_count'), sum('is_bot').alias('bot_count'))
        .withColumn('bot_ratio', col('bot_count') / col('event_count'))
    )


def aggregate_page_edit_counts_streaming(silver_df: DataFrame) -> DataFrame:
    return (
        silver_df.where(col('type') == 'edit')
        .groupBy(window('event_timestamp', '1 hour'), col('wiki'), col('title'))
        .agg(count('*').alias('edit_count'))
    )


def hourly_changes_cdf(
    silver_cdf: DataFrame,
    silver_snapshot: DataFrame,
) -> DataFrame:
    aggregation_keys = silver_cdf.select(
        col('wiki'), date_trunc('hour', col('event_timestamp')).alias('hour')
    ).distinct()

    snapshot = silver_snapshot.withColumn('hour', date_trunc('hour', col('event_timestamp')))

    return (
        aggregation_keys.join(snapshot, ['wiki', 'hour'], 'left')
        .groupBy(col('wiki'), col('hour'))
        .agg(count('id').alias('event_count'))
    )


def hourly_bot_activity_cdf(
    silver_cdf: DataFrame,
    silver_snapshot: DataFrame,
) -> DataFrame:
    aggregation_keys = silver_cdf.select(
        col('wiki'), date_trunc('hour', col('event_timestamp')).alias('hour')
    ).distinct()

    snapshot = silver_snapshot.withColumn('hour', date_trunc('hour', col('event_timestamp')))

    return (
        aggregation_keys.join(snapshot, ['wiki', 'hour'], 'left')
        .groupBy(col('wiki'), col('hour'))
        .agg(
            count(col('id')).alias('event_count'),
            sum(when(col('bot'), 1).otherwise(0)).alias('bot_count'),
        )
        .withColumn('bot_ratio', try_divide(col('bot_count'), col('event_count')))
    )


def page_edit_counts_cdf(silver_cdf: DataFrame, silver_snapshot: DataFrame) -> DataFrame:
    aggregation_keys = (
        silver_cdf.filter(col('type') == 'edit')
        .select(col('wiki'), col('title'), date_trunc('hour', col('event_timestamp')).alias('hour'))
        .distinct()
    )

    snapshot = silver_snapshot.filter(col('type') == 'edit').withColumn(
        'hour', date_trunc('hour', col('event_timestamp'))
    )
    return (
        aggregation_keys.join(snapshot, ['wiki', 'title', 'hour'], 'left')
        .groupBy('wiki', 'hour', 'title')
        .agg(count('id').alias('edit_count'))
    )


def rank_top_edited_pages(edit_counts_df: DataFrame, top_n: int = 10) -> DataFrame:
    window = Window.partitionBy('wiki', 'hour').orderBy(desc('edit_count'), asc('title'))

    return (
        edit_counts_df.filter(col('edit_count') > 0)
        .withColumn('rank', row_number().over(window))
        .where(col('rank') <= top_n)
    )


def detect_activity_spikes(hourly_changes_df: DataFrame, history_size: int = 3) -> DataFrame:
    window = Window.partitionBy(col('wiki')).orderBy(col('hour')).rowsBetween(-history_size, -1)

    return hourly_changes_df.withColumn('avg_previous', avg('event_count').over(window)).withColumn(
        'is_spike', coalesce(col('event_count') > 2 * col('avg_previous'), lit(False))
    )


def split_cdf_by_finalization(
    silver_cdf: DataFrame,
    finalized_before: datetime,
) -> tuple[DataFrame, DataFrame]:
    if finalized_before.utcoffset() != timedelta(0):
        raise ValueError('finalized_before must be timezone-aware with zero utc offset')

    if finalized_before.minute or finalized_before.second or finalized_before.microsecond:
        raise ValueError('finalized_before must be aligned to an hour')

    open_events = silver_cdf.filter(col('event_timestamp') >= finalized_before)
    closed_events = silver_cdf.filter(col('event_timestamp') < finalized_before)

    return open_events, closed_events


def extract_late_events(closed_events: DataFrame) -> DataFrame:
    return closed_events.filter(col('_change_type') == 'insert').drop('_change_type')
