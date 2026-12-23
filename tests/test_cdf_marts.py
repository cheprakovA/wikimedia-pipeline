from datetime import datetime, timezone
from dataclasses import replace
from unittest.mock import Mock

from delta import DeltaTable
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.functions import to_timestamp
import pytest

from src.s3_storage import S3Storage
from src.manifest import (
    load_source_version,
    get_delta_version
)
from src.streaming_silver_to_gold import (
    CdfMartConfig,
    build_snapshot_predicate, 
    get_affected_hour_ranges, 
    run_cdf_marts
)
from tests.conftest import SILVER_SCHEMA


def test_cdf_backfill(
    storage: S3Storage,
    spark: SparkSession,
    cdf_marts: dict[str, CdfMartConfig],
    cdf_silver_path: str,
    test_paths: dict[str, str]
):
    expected = {
        'hourly_changes': spark.createDataFrame(
            [
                ('enwiki', datetime(2026, 12, 20, 10, 0, tzinfo=timezone.utc), 2),
                ('enwiki', datetime(2026, 12, 20, 11, 0, tzinfo=timezone.utc), 1),
                ('dewiki', datetime(2026, 12, 20, 10, 0, tzinfo=timezone.utc), 1)
            ], 'wiki string, hour timestamp, event_count long'
        ),
        'hourly_bot_activity': spark.createDataFrame(
            [
                ('enwiki', datetime(2026, 12, 20, 10, 0, tzinfo=timezone.utc), 2, 1, 0.5),
                ('enwiki', datetime(2026, 12, 20, 11, 0, tzinfo=timezone.utc), 1, 0, 0.0),
                ('dewiki', datetime(2026, 12, 20, 10, 0, tzinfo=timezone.utc), 1, 1, 1.0)
            ], 'wiki string, hour timestamp, event_count long, bot_count long, bot_ratio double'
        ),
        'page_edit_counts': spark.createDataFrame(
            [
                ('enwiki', datetime(2026, 12, 20, 10, 0, tzinfo=timezone.utc), 'Python', 2),
                ('enwiki', datetime(2026, 12, 20, 11, 0, tzinfo=timezone.utc), 'Spark',  1),
                ('dewiki', datetime(2026, 12, 20, 10, 0, tzinfo=timezone.utc), 'Python', 1)
            ], 'wiki string, hour timestamp, title string, edit_count long'
        )
    }
    
    run_cdf_marts(
        spark, storage, cdf_silver_path, 
        cdf_marts, test_paths['checkpoint_key']
    )

    for name, mart in cdf_marts.items():
        path = mart.output_path
        assert DeltaTable.isDeltaTable(spark, path)

        actual = spark.read.format('delta').load(path) \
            .select(*expected[name].columns)
        assert (actual.exceptAll(expected[name]).count() +
                expected[name].exceptAll(actual).count() == 0)
    
    assert load_source_version(
        storage, test_paths['checkpoint_key']
    ) == (0, {})


def test_cdf_incremental(
    storage: S3Storage,
    spark: SparkSession,
    increment_df: DataFrame,
    cdf_marts: dict[str, CdfMartConfig],
    cdf_silver_path: str,
    test_paths: dict[str, str]
):
    expected = {
        'hourly_changes': spark.createDataFrame(
            [
                ('enwiki', datetime(2026, 12, 20, 10, 0, tzinfo=timezone.utc), 4),
                ('enwiki', datetime(2026, 12, 20, 11, 0, tzinfo=timezone.utc), 1),
                ('enwiki', datetime(2026, 12, 20, 12, 0, tzinfo=timezone.utc), 1),
                ('dewiki', datetime(2026, 12, 20, 10, 0, tzinfo=timezone.utc), 1)
            ], 'wiki string, hour timestamp, event_count long'
        ),
        'hourly_bot_activity': spark.createDataFrame(
            [
                ('enwiki', datetime(2026, 12, 20, 10, 0, tzinfo=timezone.utc), 4, 2, 0.5),
                ('enwiki', datetime(2026, 12, 20, 11, 0, tzinfo=timezone.utc), 1, 0, 0.0),
                ('enwiki', datetime(2026, 12, 20, 12, 0, tzinfo=timezone.utc), 1, 0, 0.0),
                ('dewiki', datetime(2026, 12, 20, 10, 0, tzinfo=timezone.utc), 1, 1, 1.0)
            ], 'wiki string, hour timestamp, event_count long, bot_count long, bot_ratio double'
        ),
        'page_edit_counts': spark.createDataFrame(
            [
                ('enwiki', datetime(2026, 12, 20, 10, 0, tzinfo=timezone.utc), 'Python', 3),
                ('enwiki', datetime(2026, 12, 20, 11, 0, tzinfo=timezone.utc), 'Spark',  1),
                ('enwiki', datetime(2026, 12, 20, 12, 0, tzinfo=timezone.utc), 'Spark',  1),
                ('dewiki', datetime(2026, 12, 20, 10, 0, tzinfo=timezone.utc), 'Python', 1)
            ], 'wiki string, hour timestamp, title string, edit_count long'
        )
    }
    
    run_cdf_marts(
        spark, storage, cdf_silver_path, 
        cdf_marts, test_paths['checkpoint_key']
    )

    increment_df.write.format('delta') \
        .mode('append').save(cdf_silver_path)

    run_cdf_marts(
        spark, storage, cdf_silver_path, 
        cdf_marts, test_paths['checkpoint_key']
    )

    for name, mart in cdf_marts.items():
        path = mart.output_path
        assert DeltaTable.isDeltaTable(spark, path)

        actual = spark.read.format('delta').load(path) \
            .select(*expected[name].columns)
        assert (actual.exceptAll(expected[name]).count() +
                expected[name].exceptAll(actual).count() == 0)
    
    assert load_source_version(
        storage, test_paths['checkpoint_key']
    ) == (1, {})


def test_cdf_no_changes(
    storage: S3Storage,
    spark: SparkSession,
    cdf_marts: dict[str, CdfMartConfig],
    cdf_silver_path: str,
    test_paths: dict[str, str]
):
    run_cdf_marts(
        spark, storage, cdf_silver_path, 
        cdf_marts, test_paths['checkpoint_key']
    )

    versions_before = {
        name: get_delta_version(spark, mart.output_path) 
        for name, mart in cdf_marts.items()
    }

    checkpoint_before = load_source_version(
        storage, test_paths['checkpoint_key']
    )
    assert checkpoint_before == (0, {})

    run_cdf_marts(
        spark, storage, cdf_silver_path, 
        cdf_marts, test_paths['checkpoint_key']
    )

    for name, mart in cdf_marts.items():
        assert versions_before[name] == get_delta_version(
            spark, mart.output_path
        )

    assert checkpoint_before == load_source_version(
        storage, test_paths['checkpoint_key']
    )


def test_cdf_failure_recovery(
    storage: S3Storage,
    spark: SparkSession,
    increment_df: DataFrame,
    cdf_marts: dict[str, CdfMartConfig],
    cdf_silver_path: str,
    test_paths: dict[str, str]
):
    expected = {
        'hourly_changes': spark.createDataFrame(
            [
                ('enwiki', datetime(2026, 12, 20, 10, 0, tzinfo=timezone.utc), 4),
                ('enwiki', datetime(2026, 12, 20, 11, 0, tzinfo=timezone.utc), 1),
                ('enwiki', datetime(2026, 12, 20, 12, 0, tzinfo=timezone.utc), 1),
                ('dewiki', datetime(2026, 12, 20, 10, 0, tzinfo=timezone.utc), 1)
            ], 'wiki string, hour timestamp, event_count long'
        ),
        'hourly_bot_activity': spark.createDataFrame(
            [
                ('enwiki', datetime(2026, 12, 20, 10, 0, tzinfo=timezone.utc), 4, 2, 0.5),
                ('enwiki', datetime(2026, 12, 20, 11, 0, tzinfo=timezone.utc), 1, 0, 0.0),
                ('enwiki', datetime(2026, 12, 20, 12, 0, tzinfo=timezone.utc), 1, 0, 0.0),
                ('dewiki', datetime(2026, 12, 20, 10, 0, tzinfo=timezone.utc), 1, 1, 1.0)
            ], 'wiki string, hour timestamp, event_count long, bot_count long, bot_ratio double'
        ),
        'page_edit_counts': spark.createDataFrame(
            [
                ('enwiki', datetime(2026, 12, 20, 10, 0, tzinfo=timezone.utc), 'Python', 3),
                ('enwiki', datetime(2026, 12, 20, 11, 0, tzinfo=timezone.utc), 'Spark',  1),
                ('enwiki', datetime(2026, 12, 20, 12, 0, tzinfo=timezone.utc), 'Spark',  1),
                ('dewiki', datetime(2026, 12, 20, 10, 0, tzinfo=timezone.utc), 'Python', 1)
            ], 'wiki string, hour timestamp, title string, edit_count long'
        )
    }
    
    run_cdf_marts(
        spark, storage, cdf_silver_path, 
        cdf_marts, test_paths['checkpoint_key']
    )

    increment_df.write.format('delta') \
        .mode('append').save(cdf_silver_path)

    failed_marts = cdf_marts.copy()
        
    failed_marts['hourly_bot_activity'] = replace(
        cdf_marts['hourly_bot_activity'],
        aggregation_function=Mock(
            side_effect=RuntimeError('simulated failure')
        )
    )

    with pytest.raises(RuntimeError, match='simulated'):
        run_cdf_marts(
            spark, storage, cdf_silver_path, 
            failed_marts, test_paths['checkpoint_key']
        )

    assert get_delta_version(spark, cdf_silver_path) == 1

    expected_versions = {
        'hourly_changes': 1,
        'hourly_bot_activity': 0,
        'page_edit_counts': 0
    }

    for name, mart in cdf_marts.items():
        assert get_delta_version(
                spark, mart.output_path
            ) == expected_versions[name]

    assert load_source_version(
        storage, test_paths['checkpoint_key']
    ) == (0, {})

    run_cdf_marts(
        spark, storage, cdf_silver_path, 
        cdf_marts, test_paths['checkpoint_key']
    )

    for name, mart in cdf_marts.items():
        actual = spark.read.format('delta').load(mart.output_path)
        actual = actual.select(*expected[name].columns)

        assert (actual.exceptAll(expected[name]).count() +
                expected[name].exceptAll(actual).count() == 0)

    assert load_source_version(
        storage, test_paths['checkpoint_key']
    ) == (1, {})


def test_cdf_only_log_events(
    storage: S3Storage,
    spark: SparkSession,
    cdf_marts: dict[str, CdfMartConfig],
    cdf_silver_path: str,
    test_paths: dict[str, str]
):
    expected = {
        'hourly_changes': spark.createDataFrame(
            [
                ('enwiki', datetime(2026, 12, 20, 10, 0, tzinfo=timezone.utc), 3),
                ('enwiki', datetime(2026, 12, 20, 11, 0, tzinfo=timezone.utc), 1),
                ('dewiki', datetime(2026, 12, 20, 10, 0, tzinfo=timezone.utc), 1)
            ], 'wiki string, hour timestamp, event_count long'
        ),
        'hourly_bot_activity': spark.createDataFrame(
            [
                ('enwiki', datetime(2026, 12, 20, 10, 0, tzinfo=timezone.utc), 3, 2, 2/3),
                ('enwiki', datetime(2026, 12, 20, 11, 0, tzinfo=timezone.utc), 1, 0, 0.0),
                ('dewiki', datetime(2026, 12, 20, 10, 0, tzinfo=timezone.utc), 1, 1, 1.0)
            ], 'wiki string, hour timestamp, event_count long, bot_count long, bot_ratio double'
        ),
        'page_edit_counts': spark.createDataFrame(
            [
                ('enwiki', datetime(2026, 12, 20, 10, 0, tzinfo=timezone.utc), 'Python', 2),
                ('enwiki', datetime(2026, 12, 20, 11, 0, tzinfo=timezone.utc), 'Spark',  1),
                ('dewiki', datetime(2026, 12, 20, 10, 0, tzinfo=timezone.utc), 'Python', 1)
            ], 'wiki string, hour timestamp, title string, edit_count long'
        )
    }
    run_cdf_marts(
        spark, storage, cdf_silver_path, 
        cdf_marts, test_paths['checkpoint_key']
    )

    spark.createDataFrame(
            [(5, 'enwiki', 'Python', 'log', True, '2026-12-20 10:30:00')], 
            SILVER_SCHEMA
        ).withColumn('event_timestamp', to_timestamp('event_timestamp')) \
        .write.format('delta').mode('append').save(cdf_silver_path)

    run_cdf_marts(
        spark, storage, cdf_silver_path, 
        cdf_marts, test_paths['checkpoint_key']
    )

    for name, mart in cdf_marts.items():
        path = mart.output_path
        assert DeltaTable.isDeltaTable(spark, path)

        actual = spark.read.format('delta').load(path) \
            .select(*expected[name].columns)
        assert (actual.exceptAll(expected[name]).count() +
                expected[name].exceptAll(actual).count() == 0)
    
    assert load_source_version(
        storage, test_paths['checkpoint_key']
    ) == (1, {})


def test_affected_hour_ranges(spark: SparkSession):
    df = spark.createDataFrame([
        ('2026-12-23 11:45:00',),
        ('2014-06-03 13:15:00',),
        ('2026-12-23 10:05:00',),
        ('2026-12-23 10:30:00',),
        ('2026-12-23 15:20:00',)
    ], 'event_timestamp string').withColumn(
        'event_timestamp', to_timestamp('event_timestamp')
    )

    snapshot = spark.createDataFrame([
        ('2026-12-23 09:59:59',),
        ('2026-12-23 10:00:00',),
        ('2026-12-23 11:59:59',),
        ('2026-12-23 12:00:00',),
        ('2026-12-23 14:30:00',),
        ('2026-12-23 15:00:00',),
        ('2026-12-23 16:00:00',),
        ('2014-06-03 13:30:00',)
    ], 'event_timestamp string').withColumn(
        'event_timestamp', to_timestamp('event_timestamp')
    )

    expected = [
        (datetime(2014, 6, 3, 13), datetime(2014, 6, 3, 13)),
        (datetime(2026, 12, 23, 10), datetime(2026, 12, 23, 11)),
        (datetime(2026, 12, 23, 15), datetime(2026, 12, 23, 15))
    ]

    actual = get_affected_hour_ranges(df)
    assert expected == actual

    predicate = build_snapshot_predicate(actual)
    filtered = [row[0] for row in 
                snapshot.filter(predicate).orderBy('event_timestamp').collect()]

    expected = [
        datetime(2014, 6, 3, 13, 30),
        datetime(2026, 12, 23, 10),
        datetime(2026, 12, 23, 11, 59, 59),
        datetime(2026, 12, 23, 15)
    ]

    assert expected == filtered



    