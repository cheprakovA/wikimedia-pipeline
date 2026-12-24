import argparse
from pathlib import Path
from tempfile import TemporaryDirectory

from delta import DeltaTable
from pyspark.sql import SparkSession

from scripts.common import resources
from src.config import (
    BRONZE_STREAMING_DATA_S3_PATH,
    GOLD_CDF_DATA_S3_PATH,
    LATE_EVENTS_DATA_S3_PATH,
    SILVER_STREAMING_DATA_S3_PATH,
)
from src.retention import is_checkpoint_fully_consumed


def check_vacuum_recovery(spark: SparkSession):
    # Only disposable local tables; never disable the guard on production paths.
    key = 'spark.databricks.delta.retentionDurationCheck.enabled'
    previous = spark.conf.get(key, 'true')

    with TemporaryDirectory(prefix='wiki-vacuum-') as root:
        source, sink, checkpoint = (
            str(Path(root) / name) for name in ('source', 'sink', 'checkpoint')
        )

        def consume():
            query = (
                spark.readStream.format('delta')
                .option('skipChangeCommits', 'true')
                .load(source)
                .writeStream.format('delta')
                .option('checkpointLocation', checkpoint)
                .trigger(availableNow=True)
                .start(sink)
            )
            try:
                query.awaitTermination()
            finally:
                if query.isActive:
                    query.stop()

        spark.createDataFrame([(1,), (2,), (3,)], 'id long').write.partitionBy('id').format(
            'delta'
        ).save(source)
        consume()

        DeltaTable.forPath(spark, source).delete('id = 1')

        assert not is_checkpoint_fully_consumed(spark, source, checkpoint)
        assert is_checkpoint_fully_consumed(spark, source, checkpoint, True)

        try:
            spark.conf.set(key, 'false')
            DeltaTable.forPath(spark, source).vacuum(0)
        finally:
            spark.conf.set(key, previous)

        spark.createDataFrame([(4,)], 'id long').write.format('delta').mode('append').save(source)
        assert not is_checkpoint_fully_consumed(spark, source, checkpoint, True)
        consume()
        assert sorted(row.id for row in spark.read.format('delta').load(sink).collect()) == [
            1,
            2,
            3,
            4,
        ]


def check_delta_tables_properties(spark: SparkSession):
    tables = [
        LATE_EVENTS_DATA_S3_PATH,
        BRONZE_STREAMING_DATA_S3_PATH,
        SILVER_STREAMING_DATA_S3_PATH,
        GOLD_CDF_DATA_S3_PATH + '/hourly_changes',
        GOLD_CDF_DATA_S3_PATH + '/hourly_bot_activity',
        GOLD_CDF_DATA_S3_PATH + '/page_edit_counts',
        GOLD_CDF_DATA_S3_PATH + '/top_edited_pages',
        GOLD_CDF_DATA_S3_PATH + '/detect_activity_spikes',
    ]

    for table_path in tables:
        if not DeltaTable.isDeltaTable(spark, table_path):
            print(f'not a delta table: {table_path}')
            continue
        print(table_path)
        spark.sql(
            f"SHOW TBLPROPERTIES delta.`{table_path}` ('delta.deletedFileRetentionDuration')"
        ).show(truncate=False)


def vacuum_dry_run(spark: SparkSession):
    tables = [
        LATE_EVENTS_DATA_S3_PATH,
        BRONZE_STREAMING_DATA_S3_PATH,
        SILVER_STREAMING_DATA_S3_PATH,
        GOLD_CDF_DATA_S3_PATH + '/hourly_changes',
        GOLD_CDF_DATA_S3_PATH + '/hourly_bot_activity',
        GOLD_CDF_DATA_S3_PATH + '/page_edit_counts',
        GOLD_CDF_DATA_S3_PATH + '/top_edited_pages',
        GOLD_CDF_DATA_S3_PATH + '/detect_activity_spikes',
    ]

    for table_path in tables:
        files = spark.sql(f'VACUUM delta.`{table_path}` DRY RUN')
        print(f'{table_path}: {files.count()} files eligible for deletion')


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument(
        'check', choices=['vacuum-recovery', 'delta-tables-properties', 'vacuum-dry-run']
    )
    args = parser.parse_args()

    with resources() as (spark, _):
        if args.check == 'vacuum-recovery':
            check_vacuum_recovery(spark)
        elif args.check == 'delta-tables-properties':
            check_delta_tables_properties(spark)
        elif args.check == 'vacuum-dry-run':
            vacuum_dry_run(spark)


if __name__ == '__main__':
    main()
