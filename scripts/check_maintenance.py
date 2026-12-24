import argparse
from datetime import datetime

import pyspark.sql.functions as F
from pyspark.sql import SparkSession

from scripts.common import read_delta, require, resources
from src.config import (
    BRONZE_SILVER_CHECKPOINT_S3_PATH,
    BRONZE_STREAMING_DATA_S3_PATH,
    SILVER_GOLD_CDF_CHECKPOINT_KEY,
    SILVER_STREAMING_DATA_S3_PATH,
)
from src.manifest import get_delta_version, load_source_version
from src.retention import is_checkpoint_fully_consumed
from src.s3_storage import S3Storage


def check_checkpoint(
    spark: SparkSession,
    source_path: str,
    checkpoint_path: str,
    skip_change_commits: bool = False,
):
    return is_checkpoint_fully_consumed(spark, source_path, checkpoint_path, skip_change_commits)


def check_silver_retention_preview(spark: SparkSession, storage: S3Storage):
    checkpoint = load_source_version(storage, SILVER_GOLD_CDF_CHECKPOINT_KEY)
    require(checkpoint is not None, 'missing cdf checkpoint')
    print(f'checkpoint version: {checkpoint[0]}')

    silver_version = get_delta_version(spark, SILVER_STREAMING_DATA_S3_PATH)
    require(checkpoint[0] <= silver_version, 'checkpoint ahead of silver')
    print(f'silver version: {silver_version}')

    boundary = checkpoint[1].get('finalized_before')
    finalized_before = datetime.fromisoformat(boundary) if boundary else None
    require(finalized_before is not None, 'missing finalization boundary')
    print(f'finalized before: {finalized_before}')

    silver = read_delta(spark, SILVER_STREAMING_DATA_S3_PATH, silver_version)
    counts = silver.agg(
        F.count('*').alias('total'),
        F.count(F.when(F.col('event_timestamp') < F.lit(finalized_before), 1)).alias('to_delete'),
    ).first()

    print(f'total events: {counts.total}')
    print(f'events to delete: {counts.to_delete}')
    print(f'events to retain: {counts.total - counts.to_delete}')
    print(f'retention allowed by version: {checkpoint[0] == silver_version}')


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('check', choices=['checkpoint', 'silver-retention-preview'])
    args = parser.parse_args()

    with resources() as (spark, storage):
        if args.check == 'checkpoint':
            print(
                'bronze fully consumed:',
                check_checkpoint(
                    spark, BRONZE_STREAMING_DATA_S3_PATH, BRONZE_SILVER_CHECKPOINT_S3_PATH, True
                ),
            )
        elif args.check == 'silver-retention-preview':
            check_silver_retention_preview(spark, storage)


if __name__ == '__main__':
    main()
