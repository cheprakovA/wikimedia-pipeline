import argparse

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from scripts.common import read_delta, require, resources
from src.config import BRONZE_STREAMING_DATA_S3_PATH, SILVER_STREAMING_DATA_S3_PATH
from src.streaming_bronze_to_silver import BRONZE_SCHEMA
from src.transformations import transform_bronze_to_silver


def check_silver_quality(df: DataFrame):
    invalid = F.lit(False)

    for name in ('wiki', 'id', 'title', 'type', 'event_timestamp'):
        invalid = invalid | F.col(name).isNull()
    for name in ('wiki', 'title', 'type'):
        invalid = invalid | (F.trim(F.col(name)) == '')

    require(df.filter(invalid).isEmpty(), 'invalid silver rows')
    require(
        df.groupBy('wiki', 'id').count().filter('count > 1').isEmpty(),
        'duplicate silver keys',
    )


def missing_silver_keys(bronze: DataFrame, silver: DataFrame):
    valid = transform_bronze_to_silver(
        bronze.select(F.from_json('raw_json', BRONZE_SCHEMA).alias('event')).select('event.*')
    )
    return valid.select('wiki', 'id').join(
        silver.select('wiki', 'id'),
        ['wiki', 'id'],
        'left_anti',
    )


def bronze_lag_stats(bronze: DataFrame):
    event_ts = F.get_json_object('raw_json', '$.timestamp').try_cast('long')

    return (
        bronze.withColumn('lag_seconds', F.col('kafka_timestamp').cast('long') - event_ts)
        .groupBy(F.get_json_object('raw_json', '$.meta.topic').alias('topic'))
        .agg(
            F.count('*').alias('events'),
            F.avg('lag_seconds').alias('avg_lag_seconds'),
            F.percentile_approx('lag_seconds', 0.5).alias('median_lag_seconds'),
            F.max('lag_seconds').alias('max_lag_seconds'),
        )
    )


def table_timestamp_stats(df: DataFrame, column: str):
    return df.agg(
        F.count('*').alias('rows'),
        F.min(column).alias('min_ts'),
        F.max(column).alias('max_ts'),
    )


def bronze_lag_latest(bronze: DataFrame):
    return (
        bronze.filter(F.col('kafka_timestamp') >= F.now() - F.expr('INTERVAL 10 MINUTES'))
        .withColumn(
            'event_timestamp',
            F.get_json_object('raw_json', '$.timestamp').cast('long'),
        )
        .withColumn(
            'lag_seconds',
            F.col('kafka_timestamp').cast('long') - F.col('event_timestamp'),
        )
        .withColumn('source_topic', F.get_json_object('raw_json', '$.meta.topic'))
        .groupBy('source_topic')
        .agg(
            F.count('*').alias('events'),
            F.median('lag_seconds').alias('median_lag'),
            F.percentile_approx('lag_seconds', 0.95).alias('p95_lag'),
            F.max('lag_seconds').alias('max_lag'),
        )
    )


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('check', choices=['quality', 'lag', 'lag-latest', 'stats', 'missing'])
    args = parser.parse_args()

    with resources() as (spark, _):
        silver = read_delta(spark, SILVER_STREAMING_DATA_S3_PATH)

        if args.check == 'quality':
            check_silver_quality(silver)
            print('silver quality passed')
        elif args.check == 'stats':
            table_timestamp_stats(silver, 'event_timestamp').show(truncate=False)
        else:
            bronze = read_delta(spark, BRONZE_STREAMING_DATA_S3_PATH)

            if args.check == 'lag':
                bronze_lag_stats(bronze).show(truncate=False)
            elif args.check == 'lag-latest':
                bronze_lag_latest(bronze).show(truncate=False)
            else:
                # diagnostic only: backlog and retention can explain missing keys
                missing_silver_keys(bronze, silver).show(30, truncate=False)


if __name__ == '__main__':
    main()
