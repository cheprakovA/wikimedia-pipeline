from pyspark.sql import DataFrame, SparkSession

from scripts.common import assert_same_rows, require, resources
from src.config import SILVER_GOLD_CDF_CHECKPOINT_KEY, SILVER_STREAMING_DATA_S3_PATH
from src.manifest import get_delta_version, load_source_version
from src.s3_storage import S3Storage
from src.streaming_silver_to_gold import (
    build_snapshot_predicate,
    get_affected_hour_ranges,
)
from src.transformations import (
    hourly_bot_activity_cdf,
    hourly_changes_cdf,
    page_edit_counts_cdf,
)


def read_cdf(spark: SparkSession, path: str, start: int, end: int):
    return (
        spark.read.format('delta')
        .option('readChangeFeed', 'true')
        .option('startingVersion', start)
        .option('endingVersion', end)
        .load(path)
    )


def pending_cdf(spark: SparkSession, storage: S3Storage):
    checkpoint = load_source_version(storage, SILVER_GOLD_CDF_CHECKPOINT_KEY)
    require(checkpoint is not None, 'missing cdf checkpoint')
    end = get_delta_version(spark, SILVER_STREAMING_DATA_S3_PATH)
    require(checkpoint[0] <= end, 'checkpoint ahead of silver')
    if checkpoint[0] == end:
        return None
    return read_cdf(spark, SILVER_STREAMING_DATA_S3_PATH, checkpoint[0] + 1, end)


def check_snapshot_predicate(cdf: DataFrame, snapshot: DataFrame):
    ranges = get_affected_hour_ranges(cdf)
    filtered = snapshot.filter(build_snapshot_predicate(ranges))
    for transform in (hourly_changes_cdf, hourly_bot_activity_cdf, page_edit_counts_cdf):
        assert_same_rows(transform(cdf, filtered), transform(cdf, snapshot))


def main():
    with resources() as (spark, storage):
        cdf = pending_cdf(spark, storage)
        if cdf is None:
            print('no pending cdf versions')
        else:
            cdf.groupBy('_commit_version', '_change_type').count().orderBy('_commit_version').show(
                truncate=False
            )
            print(f'affected hour ranges: {get_affected_hour_ranges(cdf)}')


if __name__ == '__main__':
    main()
