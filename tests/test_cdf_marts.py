from dataclasses import replace
from datetime import UTC, datetime, timedelta, timezone
from unittest.mock import Mock

import pytest
from delta import DeltaTable
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.functions import to_timestamp

from src.manifest import get_delta_version, load_source_version, save_source_version
from src.s3_storage import S3Storage
from src.streaming_silver_to_gold import (
    CdfMartConfig,
    build_snapshot_predicate,
    calculate_finalized_before,
    get_affected_hour_ranges,
    merge_late_events,
    run_cdf_marts,
)
from tests.conftest import SILVER_SCHEMA


def test_cdf_backfill(
    storage: S3Storage,
    spark: SparkSession,
    cdf_marts: dict[str, CdfMartConfig],
    cdf_silver_path: str,
    test_paths: dict[str, str],
):
    expected = {
        'hourly_changes': spark.createDataFrame(
            [
                ('enwiki', datetime(2026, 12, 20, 10, 0, tzinfo=UTC), 2),
                ('enwiki', datetime(2026, 12, 20, 11, 0, tzinfo=UTC), 1),
                ('dewiki', datetime(2026, 12, 20, 10, 0, tzinfo=UTC), 1),
            ],
            'wiki string, hour timestamp, event_count long',
        ),
        'hourly_bot_activity': spark.createDataFrame(
            [
                ('enwiki', datetime(2026, 12, 20, 10, 0, tzinfo=UTC), 2, 1, 0.5),
                ('enwiki', datetime(2026, 12, 20, 11, 0, tzinfo=UTC), 1, 0, 0.0),
                ('dewiki', datetime(2026, 12, 20, 10, 0, tzinfo=UTC), 1, 1, 1.0),
            ],
            'wiki string, hour timestamp, event_count long, bot_count long, bot_ratio double',
        ),
        'page_edit_counts': spark.createDataFrame(
            [
                ('enwiki', datetime(2026, 12, 20, 10, 0, tzinfo=UTC), 'Python', 2),
                ('enwiki', datetime(2026, 12, 20, 11, 0, tzinfo=UTC), 'Spark', 1),
                ('dewiki', datetime(2026, 12, 20, 10, 0, tzinfo=UTC), 'Python', 1),
            ],
            'wiki string, hour timestamp, title string, edit_count long',
        ),
    }

    run_cdf_marts(
        spark,
        storage,
        cdf_silver_path,
        cdf_marts,
        test_paths['checkpoint_key'],
        datetime(2026, 12, 20, 15, tzinfo=UTC),
        test_paths['late_events'],
    )

    for name, mart in cdf_marts.items():
        path = mart.output_path
        assert DeltaTable.isDeltaTable(spark, path)

        actual = spark.read.format('delta').load(path).select(*expected[name].columns)
        assert (
            actual.exceptAll(expected[name]).count() + expected[name].exceptAll(actual).count() == 0
        )

    assert load_source_version(storage, test_paths['checkpoint_key']) == (
        0,
        {'finalized_before': '2026-12-13T15:00:00+00:00'},
    )


def test_cdf_incremental(
    storage: S3Storage,
    spark: SparkSession,
    increment_df: DataFrame,
    cdf_marts: dict[str, CdfMartConfig],
    cdf_silver_path: str,
    test_paths: dict[str, str],
):
    expected = {
        'hourly_changes': spark.createDataFrame(
            [
                ('enwiki', datetime(2026, 12, 20, 10, 0, tzinfo=UTC), 4),
                ('enwiki', datetime(2026, 12, 20, 11, 0, tzinfo=UTC), 1),
                ('enwiki', datetime(2026, 12, 20, 12, 0, tzinfo=UTC), 1),
                ('dewiki', datetime(2026, 12, 20, 10, 0, tzinfo=UTC), 1),
            ],
            'wiki string, hour timestamp, event_count long',
        ),
        'hourly_bot_activity': spark.createDataFrame(
            [
                ('enwiki', datetime(2026, 12, 20, 10, 0, tzinfo=UTC), 4, 2, 0.5),
                ('enwiki', datetime(2026, 12, 20, 11, 0, tzinfo=UTC), 1, 0, 0.0),
                ('enwiki', datetime(2026, 12, 20, 12, 0, tzinfo=UTC), 1, 0, 0.0),
                ('dewiki', datetime(2026, 12, 20, 10, 0, tzinfo=UTC), 1, 1, 1.0),
            ],
            'wiki string, hour timestamp, event_count long, bot_count long, bot_ratio double',
        ),
        'page_edit_counts': spark.createDataFrame(
            [
                ('enwiki', datetime(2026, 12, 20, 10, 0, tzinfo=UTC), 'Python', 3),
                ('enwiki', datetime(2026, 12, 20, 11, 0, tzinfo=UTC), 'Spark', 1),
                ('enwiki', datetime(2026, 12, 20, 12, 0, tzinfo=UTC), 'Spark', 1),
                ('dewiki', datetime(2026, 12, 20, 10, 0, tzinfo=UTC), 'Python', 1),
            ],
            'wiki string, hour timestamp, title string, edit_count long',
        ),
    }

    run_cdf_marts(
        spark,
        storage,
        cdf_silver_path,
        cdf_marts,
        test_paths['checkpoint_key'],
        datetime(2026, 12, 20, 15, tzinfo=UTC),
        test_paths['late_events'],
    )

    increment_df.write.format('delta').mode('append').save(cdf_silver_path)

    run_cdf_marts(
        spark,
        storage,
        cdf_silver_path,
        cdf_marts,
        test_paths['checkpoint_key'],
        datetime(2026, 12, 20, 15, tzinfo=UTC),
        test_paths['late_events'],
    )

    for name, mart in cdf_marts.items():
        path = mart.output_path
        assert DeltaTable.isDeltaTable(spark, path)

        actual = spark.read.format('delta').load(path).select(*expected[name].columns)
        assert (
            actual.exceptAll(expected[name]).count() + expected[name].exceptAll(actual).count() == 0
        )

    assert load_source_version(storage, test_paths['checkpoint_key']) == (
        1,
        {'finalized_before': '2026-12-13T15:00:00+00:00'},
    )


def test_cdf_no_changes(
    storage: S3Storage,
    spark: SparkSession,
    cdf_marts: dict[str, CdfMartConfig],
    cdf_silver_path: str,
    test_paths: dict[str, str],
):
    run_cdf_marts(
        spark,
        storage,
        cdf_silver_path,
        cdf_marts,
        test_paths['checkpoint_key'],
        datetime(2026, 12, 20, 15, tzinfo=UTC),
        test_paths['late_events'],
    )

    versions_before = {
        name: get_delta_version(spark, mart.output_path) for name, mart in cdf_marts.items()
    }

    checkpoint_before = load_source_version(storage, test_paths['checkpoint_key'])
    assert checkpoint_before == (0, {'finalized_before': '2026-12-13T15:00:00+00:00'})

    run_cdf_marts(
        spark,
        storage,
        cdf_silver_path,
        cdf_marts,
        test_paths['checkpoint_key'],
        datetime(2026, 12, 20, 15, tzinfo=UTC),
        test_paths['late_events'],
    )

    for name, mart in cdf_marts.items():
        assert versions_before[name] == get_delta_version(spark, mart.output_path)

    assert checkpoint_before == load_source_version(storage, test_paths['checkpoint_key'])


def test_cdf_failure_recovery(
    storage: S3Storage,
    spark: SparkSession,
    increment_df: DataFrame,
    cdf_marts: dict[str, CdfMartConfig],
    cdf_silver_path: str,
    test_paths: dict[str, str],
):
    expected = {
        'hourly_changes': spark.createDataFrame(
            [
                ('enwiki', datetime(2026, 12, 20, 10, 0, tzinfo=UTC), 4),
                ('enwiki', datetime(2026, 12, 20, 11, 0, tzinfo=UTC), 1),
                ('enwiki', datetime(2026, 12, 20, 12, 0, tzinfo=UTC), 1),
                ('dewiki', datetime(2026, 12, 20, 10, 0, tzinfo=UTC), 1),
            ],
            'wiki string, hour timestamp, event_count long',
        ),
        'hourly_bot_activity': spark.createDataFrame(
            [
                ('enwiki', datetime(2026, 12, 20, 10, 0, tzinfo=UTC), 4, 2, 0.5),
                ('enwiki', datetime(2026, 12, 20, 11, 0, tzinfo=UTC), 1, 0, 0.0),
                ('enwiki', datetime(2026, 12, 20, 12, 0, tzinfo=UTC), 1, 0, 0.0),
                ('dewiki', datetime(2026, 12, 20, 10, 0, tzinfo=UTC), 1, 1, 1.0),
            ],
            'wiki string, hour timestamp, event_count long, bot_count long, bot_ratio double',
        ),
        'page_edit_counts': spark.createDataFrame(
            [
                ('enwiki', datetime(2026, 12, 20, 10, 0, tzinfo=UTC), 'Python', 3),
                ('enwiki', datetime(2026, 12, 20, 11, 0, tzinfo=UTC), 'Spark', 1),
                ('enwiki', datetime(2026, 12, 20, 12, 0, tzinfo=UTC), 'Spark', 1),
                ('dewiki', datetime(2026, 12, 20, 10, 0, tzinfo=UTC), 'Python', 1),
            ],
            'wiki string, hour timestamp, title string, edit_count long',
        ),
    }

    run_cdf_marts(
        spark,
        storage,
        cdf_silver_path,
        cdf_marts,
        test_paths['checkpoint_key'],
        datetime(2026, 12, 20, 15, tzinfo=UTC),
        test_paths['late_events'],
    )

    increment_df.write.format('delta').mode('append').save(cdf_silver_path)

    failed_marts = cdf_marts.copy()

    failed_marts['hourly_bot_activity'] = replace(
        cdf_marts['hourly_bot_activity'],
        aggregation_function=Mock(side_effect=RuntimeError('simulated failure')),
    )

    with pytest.raises(RuntimeError, match='simulated'):
        run_cdf_marts(
            spark,
            storage,
            cdf_silver_path,
            failed_marts,
            test_paths['checkpoint_key'],
            datetime(2026, 12, 20, 15, tzinfo=UTC),
            test_paths['late_events'],
        )

    assert get_delta_version(spark, cdf_silver_path) == 1

    expected_versions = {
        'hourly_changes': 1,
        'hourly_bot_activity': 0,
        'page_edit_counts': 0,
    }

    for name, mart in cdf_marts.items():
        assert get_delta_version(spark, mart.output_path) == expected_versions[name]

    assert load_source_version(storage, test_paths['checkpoint_key']) == (
        0,
        {'finalized_before': '2026-12-13T15:00:00+00:00'},
    )

    run_cdf_marts(
        spark,
        storage,
        cdf_silver_path,
        cdf_marts,
        test_paths['checkpoint_key'],
        datetime(2026, 12, 20, 15, tzinfo=UTC),
        test_paths['late_events'],
    )

    for name, mart in cdf_marts.items():
        actual = spark.read.format('delta').load(mart.output_path)
        actual = actual.select(*expected[name].columns)

        assert (
            actual.exceptAll(expected[name]).count() + expected[name].exceptAll(actual).count() == 0
        )

    assert load_source_version(storage, test_paths['checkpoint_key']) == (
        1,
        {'finalized_before': '2026-12-13T15:00:00+00:00'},
    )


def test_cdf_only_log_events(
    storage: S3Storage,
    spark: SparkSession,
    cdf_marts: dict[str, CdfMartConfig],
    cdf_silver_path: str,
    test_paths: dict[str, str],
):
    expected = {
        'hourly_changes': spark.createDataFrame(
            [
                ('enwiki', datetime(2026, 12, 20, 10, 0, tzinfo=UTC), 3),
                ('enwiki', datetime(2026, 12, 20, 11, 0, tzinfo=UTC), 1),
                ('dewiki', datetime(2026, 12, 20, 10, 0, tzinfo=UTC), 1),
            ],
            'wiki string, hour timestamp, event_count long',
        ),
        'hourly_bot_activity': spark.createDataFrame(
            [
                ('enwiki', datetime(2026, 12, 20, 10, 0, tzinfo=UTC), 3, 2, 2 / 3),
                ('enwiki', datetime(2026, 12, 20, 11, 0, tzinfo=UTC), 1, 0, 0.0),
                ('dewiki', datetime(2026, 12, 20, 10, 0, tzinfo=UTC), 1, 1, 1.0),
            ],
            'wiki string, hour timestamp, event_count long, bot_count long, bot_ratio double',
        ),
        'page_edit_counts': spark.createDataFrame(
            [
                ('enwiki', datetime(2026, 12, 20, 10, 0, tzinfo=UTC), 'Python', 2),
                ('enwiki', datetime(2026, 12, 20, 11, 0, tzinfo=UTC), 'Spark', 1),
                ('dewiki', datetime(2026, 12, 20, 10, 0, tzinfo=UTC), 'Python', 1),
            ],
            'wiki string, hour timestamp, title string, edit_count long',
        ),
    }

    run_cdf_marts(
        spark,
        storage,
        cdf_silver_path,
        cdf_marts,
        test_paths['checkpoint_key'],
        datetime(2026, 12, 20, 15, tzinfo=UTC),
        test_paths['late_events'],
    )

    spark.createDataFrame(
        [(5, 'enwiki', 'Python', 'log', True, '2026-12-20 10:30:00')], SILVER_SCHEMA
    ).withColumn('event_timestamp', to_timestamp('event_timestamp')).write.format('delta').mode(
        'append'
    ).save(cdf_silver_path)

    run_cdf_marts(
        spark,
        storage,
        cdf_silver_path,
        cdf_marts,
        test_paths['checkpoint_key'],
        datetime(2026, 12, 20, 15, tzinfo=UTC),
        test_paths['late_events'],
    )

    for name, mart in cdf_marts.items():
        path = mart.output_path
        assert DeltaTable.isDeltaTable(spark, path)

        actual = spark.read.format('delta').load(path).select(*expected[name].columns)
        assert (
            actual.exceptAll(expected[name]).count() + expected[name].exceptAll(actual).count() == 0
        )

    assert load_source_version(storage, test_paths['checkpoint_key']) == (
        1,
        {'finalized_before': '2026-12-13T15:00:00+00:00'},
    )


def test_affected_hour_ranges(spark: SparkSession):
    df = spark.createDataFrame(
        [
            ('2026-12-23 11:45:00',),
            ('2014-06-03 13:15:00',),
            ('2026-12-23 10:05:00',),
            ('2026-12-23 10:30:00',),
            ('2026-12-23 15:20:00',),
        ],
        'event_timestamp string',
    ).withColumn('event_timestamp', to_timestamp('event_timestamp'))

    snapshot = spark.createDataFrame(
        [
            ('2026-12-23 09:59:59',),
            ('2026-12-23 10:00:00',),
            ('2026-12-23 11:59:59',),
            ('2026-12-23 12:00:00',),
            ('2026-12-23 14:30:00',),
            ('2026-12-23 15:00:00',),
            ('2026-12-23 16:00:00',),
            ('2014-06-03 13:30:00',),
        ],
        'event_timestamp string',
    ).withColumn('event_timestamp', to_timestamp('event_timestamp'))

    expected = [
        (datetime(2014, 6, 3, 13), datetime(2014, 6, 3, 13)),
        (datetime(2026, 12, 23, 10), datetime(2026, 12, 23, 11)),
        (datetime(2026, 12, 23, 15), datetime(2026, 12, 23, 15)),
    ]

    actual = get_affected_hour_ranges(df)
    assert expected == actual

    predicate = build_snapshot_predicate(actual)
    filtered = [row[0] for row in snapshot.filter(predicate).orderBy('event_timestamp').collect()]

    expected = [
        datetime(2014, 6, 3, 13, 30),
        datetime(2026, 12, 23, 10),
        datetime(2026, 12, 23, 11, 59, 59),
        datetime(2026, 12, 23, 15),
    ]

    assert expected == filtered


@pytest.mark.parametrize(
    ('previous', 'expected'),
    [
        (None, datetime(2026, 12, 17, 10, tzinfo=UTC)),
        (
            datetime(2026, 12, 17, 9, tzinfo=UTC),
            datetime(2026, 12, 17, 10, tzinfo=UTC),
        ),
        (
            datetime(2026, 12, 17, 11, tzinfo=UTC),
            datetime(2026, 12, 17, 11, tzinfo=UTC),
        ),
    ],
)
def test_calculate_finalized_before(previous: datetime | None, expected: datetime):
    now = datetime(2026, 12, 24, 10, 35, 42, tzinfo=UTC)

    assert calculate_finalized_before(now, previous) == expected


@pytest.mark.parametrize('retention_days', [0, -1])
def test_invalid_retention_days(retention_days: int):
    now = datetime(2026, 12, 24, 10, tzinfo=UTC)

    with pytest.raises(ValueError, match='retention_days'):
        calculate_finalized_before(now, None, retention_days)


@pytest.mark.parametrize(
    'invalid_datetime',
    [
        datetime(2026, 12, 17, 10),
        datetime(2026, 12, 17, 10, tzinfo=timezone(timedelta(hours=2))),
    ],
)
def test_invalid_finalization_timezone(invalid_datetime: datetime):
    now = datetime(2026, 12, 24, 10, tzinfo=UTC)

    with pytest.raises(ValueError, match='timezone-aware'):
        calculate_finalized_before(now, invalid_datetime)

    with pytest.raises(ValueError, match='timezone-aware'):
        calculate_finalized_before(invalid_datetime, None)


def test_unaligned_previous_finalized_before():
    now = datetime(2026, 12, 24, 10, tzinfo=UTC)
    previous = datetime(2026, 12, 17, 9, 30, tzinfo=UTC)

    with pytest.raises(ValueError, match='aligned to an hour'):
        calculate_finalized_before(now, previous)


def test_merge_late_events(spark: SparkSession, test_paths: dict[str, str]):
    schema = 'id long, wiki string, _commit_version long'

    first_batch = spark.createDataFrame(
        [
            (1, 'enwiki', 12),
            (1, 'enwiki', 10),
            (2, 'enwiki', 11),
        ],
        schema,
    )

    expected = spark.createDataFrame(
        [
            (1, 'enwiki', 10),
            (2, 'enwiki', 11),
        ],
        schema,
    )

    merge_late_events(spark, first_batch, test_paths['late_events'])
    actual = spark.read.format('delta').load(test_paths['late_events'])

    assert actual.exceptAll(expected).count() + expected.exceptAll(actual).count() == 0

    second_batch = spark.createDataFrame(
        [
            (1, 'enwiki', 15),
            (1, 'dewiki', 15),
            (3, 'enwiki', 16),
            (3, 'enwiki', 17),
        ],
        schema,
    )

    expected = spark.createDataFrame(
        [
            (1, 'enwiki', 10),
            (2, 'enwiki', 11),
            (1, 'dewiki', 15),
            (3, 'enwiki', 16),
        ],
        schema,
    )

    merge_late_events(spark, second_batch, test_paths['late_events'])
    actual = spark.read.format('delta').load(test_paths['late_events'])

    assert actual.exceptAll(expected).count() + expected.exceptAll(actual).count() == 0

    merge_late_events(spark, second_batch, test_paths['late_events'])
    actual = spark.read.format('delta').load(test_paths['late_events'])

    assert actual.exceptAll(expected).count() + expected.exceptAll(actual).count() == 0


def test_cdf_finalization(
    spark: SparkSession,
    storage: S3Storage,
    test_paths: dict[str, str],
    cdf_silver_path: str,
    cdf_marts: dict[str, CdfMartConfig],
):
    run_cdf_marts(
        spark,
        storage,
        cdf_silver_path,
        cdf_marts,
        test_paths['checkpoint_key'],
        datetime(2026, 12, 27, 11, tzinfo=UTC),
        test_paths['late_events'],
    )

    assert load_source_version(storage, test_paths['checkpoint_key']) == (
        0,
        {'finalized_before': '2026-12-20T11:00:00+00:00'},
    )

    assert DeltaTable.isDeltaTable(spark, test_paths['hourly_changes'])
    assert DeltaTable.isDeltaTable(spark, test_paths['hourly_bot_activity'])
    assert DeltaTable.isDeltaTable(spark, test_paths['page_edit_counts'])
    assert not DeltaTable.isDeltaTable(spark, test_paths['late_events'])

    df = spark.createDataFrame(
        [
            (5, 'enwiki', 'Python', 'edit', True, '2026-12-20 10:30:00'),
            (6, 'enwiki', 'Spark', 'edit', True, '2026-12-20 11:30:00'),
            (7, 'enwiki', 'Kafka', 'edit', False, '2026-12-20 12:10:00'),
        ],
        SILVER_SCHEMA,
    ).withColumn('event_timestamp', to_timestamp('event_timestamp'))

    df.write.format('delta').mode('append').save(cdf_silver_path)

    run_cdf_marts(
        spark,
        storage,
        cdf_silver_path,
        cdf_marts,
        test_paths['checkpoint_key'],
        datetime(2026, 12, 27, 13, tzinfo=UTC),
        test_paths['late_events'],
    )

    expected_late_events = spark.createDataFrame(
        [
            (5, 'enwiki', 'Python', 'edit', True, '2026-12-20 10:30:00'),
        ],
        SILVER_SCHEMA,
    ).withColumn('event_timestamp', to_timestamp('event_timestamp'))

    actual_late_events = spark.read.format('delta').load(test_paths['late_events'])

    assert actual_late_events.select('_commit_version').first()[0] == 1

    actual_late_events = actual_late_events.select(
        'id', 'wiki', 'title', 'type', 'bot', 'event_timestamp'
    )

    assert (
        actual_late_events.exceptAll(expected_late_events).count()
        + expected_late_events.exceptAll(actual_late_events).count()
        == 0
    )
    assert load_source_version(storage, test_paths['checkpoint_key']) == (
        1,
        {'finalized_before': '2026-12-20T13:00:00+00:00'},
    )

    expected = {
        'hourly_changes': spark.createDataFrame(
            [
                ('enwiki', datetime(2026, 12, 20, 10, 0, tzinfo=UTC), 2),
                ('enwiki', datetime(2026, 12, 20, 11, 0, tzinfo=UTC), 2),
                ('enwiki', datetime(2026, 12, 20, 12, 0, tzinfo=UTC), 1),
                ('dewiki', datetime(2026, 12, 20, 10, 0, tzinfo=UTC), 1),
            ],
            'wiki string, hour timestamp, event_count long',
        ),
        'hourly_bot_activity': spark.createDataFrame(
            [
                ('enwiki', datetime(2026, 12, 20, 10, 0, tzinfo=UTC), 2, 1, 0.5),
                ('enwiki', datetime(2026, 12, 20, 11, 0, tzinfo=UTC), 2, 1, 0.5),
                ('enwiki', datetime(2026, 12, 20, 12, 0, tzinfo=UTC), 1, 0, 0.0),
                ('dewiki', datetime(2026, 12, 20, 10, 0, tzinfo=UTC), 1, 1, 1.0),
            ],
            'wiki string, hour timestamp, event_count long, bot_count long, bot_ratio double',
        ),
        'page_edit_counts': spark.createDataFrame(
            [
                ('enwiki', datetime(2026, 12, 20, 10, 0, tzinfo=UTC), 'Python', 2),
                ('enwiki', datetime(2026, 12, 20, 11, 0, tzinfo=UTC), 'Spark', 2),
                ('enwiki', datetime(2026, 12, 20, 12, 0, tzinfo=UTC), 'Kafka', 1),
                ('dewiki', datetime(2026, 12, 20, 10, 0, tzinfo=UTC), 'Python', 1),
            ],
            'wiki string, hour timestamp, title string, edit_count long',
        ),
    }

    for name, mart in cdf_marts.items():
        path = mart.output_path
        actual = spark.read.format('delta').load(path).select(*expected[name].columns)
        assert (
            actual.exceptAll(expected[name]).count() + expected[name].exceptAll(actual).count() == 0
        )


def test_cdf_retention_deletes(
    spark: SparkSession,
    storage: S3Storage,
    test_paths: dict[str, str],
    cdf_silver_path: str,
    cdf_marts: dict[str, CdfMartConfig],
):
    run_cdf_marts(
        spark,
        storage,
        cdf_silver_path,
        cdf_marts,
        test_paths['checkpoint_key'],
        datetime(2026, 12, 27, 11, tzinfo=UTC),
        test_paths['late_events'],
    )

    delta_table = DeltaTable.forPath(spark, cdf_silver_path)
    delta_table.delete("event_timestamp < '2026-12-20 11:00:00'")

    expected = spark.createDataFrame(
        [(3, 'enwiki', 'Spark', 'edit', False, '2026-12-20 11:10:00')], SILVER_SCHEMA
    ).withColumn('event_timestamp', to_timestamp('event_timestamp'))
    actual = spark.read.format('delta').load(cdf_silver_path)

    assert actual.exceptAll(expected).count() == 0
    assert expected.exceptAll(actual).count() == 0
    assert get_delta_version(spark, cdf_silver_path) == 1

    run_cdf_marts(
        spark,
        storage,
        cdf_silver_path,
        cdf_marts,
        test_paths['checkpoint_key'],
        datetime(2026, 12, 27, 12, tzinfo=UTC),
        test_paths['late_events'],
    )

    for mart in cdf_marts.values():
        expected = spark.read.format('delta').option('versionAsOf', 0).load(mart.output_path)
        actual = spark.read.format('delta').load(mart.output_path)

        assert actual.exceptAll(expected).count() == 0
        assert expected.exceptAll(actual).count() == 0
        assert get_delta_version(spark, mart.output_path) == 0

    assert load_source_version(storage, test_paths['checkpoint_key']) == (
        1,
        {'finalized_before': '2026-12-20T12:00:00+00:00'},
    )

    assert spark.read.format('delta').load(test_paths['late_events']).count() == 0


def test_cdf_finalization_no_changes(
    spark: SparkSession,
    storage: S3Storage,
    test_paths: dict[str, str],
    cdf_silver_path: str,
    cdf_marts: dict[str, CdfMartConfig],
):
    run_cdf_marts(
        spark,
        storage,
        cdf_silver_path,
        cdf_marts,
        test_paths['checkpoint_key'],
        datetime(2026, 12, 27, 11, tzinfo=UTC),
        test_paths['late_events'],
    )

    run_cdf_marts(
        spark,
        storage,
        cdf_silver_path,
        cdf_marts,
        test_paths['checkpoint_key'],
        datetime(2026, 12, 27, 13, tzinfo=UTC),
        test_paths['late_events'],
    )

    assert load_source_version(storage, test_paths['checkpoint_key']) == (
        0,
        {'finalized_before': '2026-12-20T13:00:00+00:00'},
    )
    assert get_delta_version(spark, cdf_silver_path) == 0
    assert not DeltaTable.isDeltaTable(spark, test_paths['late_events'])

    for mart in cdf_marts.values():
        assert get_delta_version(spark, mart.output_path) == 0


def test_cdf_finalization_migration(
    spark: SparkSession,
    storage: S3Storage,
    test_paths: dict[str, str],
    cdf_silver_path: str,
    cdf_marts: dict[str, CdfMartConfig],
):
    run_cdf_marts(
        spark,
        storage,
        cdf_silver_path,
        cdf_marts,
        test_paths['checkpoint_key'],
        datetime(2026, 12, 27, 11, tzinfo=UTC),
        test_paths['late_events'],
    )

    save_source_version(storage, test_paths['checkpoint_key'], 0)
    assert load_source_version(storage, test_paths['checkpoint_key']) == (0, {})

    df = spark.createDataFrame(
        [(5, 'enwiki', 'Python', 'edit', True, '2026-12-20 10:30:00')], SILVER_SCHEMA
    ).withColumn('event_timestamp', to_timestamp('event_timestamp'))

    df.write.format('delta').mode('append').save(cdf_silver_path)

    run_cdf_marts(
        spark,
        storage,
        cdf_silver_path,
        cdf_marts,
        test_paths['checkpoint_key'],
        datetime(2026, 12, 27, 13, tzinfo=UTC),
        test_paths['late_events'],
    )

    expected = {
        'hourly_changes': spark.createDataFrame(
            [
                ('enwiki', datetime(2026, 12, 20, 10, tzinfo=UTC), 3),
                ('enwiki', datetime(2026, 12, 20, 11, tzinfo=UTC), 1),
                ('dewiki', datetime(2026, 12, 20, 10, tzinfo=UTC), 1),
            ],
            'wiki string, hour timestamp, event_count long',
        ),
        'hourly_bot_activity': spark.createDataFrame(
            [
                ('enwiki', datetime(2026, 12, 20, 10, tzinfo=UTC), 3, 2, 2 / 3),
                ('enwiki', datetime(2026, 12, 20, 11, tzinfo=UTC), 1, 0, 0.0),
                ('dewiki', datetime(2026, 12, 20, 10, tzinfo=UTC), 1, 1, 1.0),
            ],
            'wiki string, hour timestamp, event_count long, bot_count long, bot_ratio double',
        ),
        'page_edit_counts': spark.createDataFrame(
            [
                ('enwiki', datetime(2026, 12, 20, 10, tzinfo=UTC), 'Python', 3),
                ('enwiki', datetime(2026, 12, 20, 11, tzinfo=UTC), 'Spark', 1),
                ('dewiki', datetime(2026, 12, 20, 10, tzinfo=UTC), 'Python', 1),
            ],
            'wiki string, hour timestamp, title string, edit_count long',
        ),
    }

    for name, mart in cdf_marts.items():
        actual = spark.read.format('delta').load(mart.output_path).select(*expected[name].columns)

        assert actual.exceptAll(expected[name]).count() == 0
        assert expected[name].exceptAll(actual).count() == 0
        assert get_delta_version(spark, mart.output_path) == 1

    assert not DeltaTable.isDeltaTable(spark, test_paths['late_events'])

    assert load_source_version(storage, test_paths['checkpoint_key']) == (
        1,
        {'finalized_before': '2026-12-20T13:00:00+00:00'},
    )


def test_cdf_finalization_failure_recovery(
    spark: SparkSession,
    storage: S3Storage,
    test_paths: dict[str, str],
    cdf_silver_path: str,
    cdf_marts: dict[str, CdfMartConfig],
):
    run_cdf_marts(
        spark,
        storage,
        cdf_silver_path,
        cdf_marts,
        test_paths['checkpoint_key'],
        datetime(2026, 12, 27, 11, tzinfo=UTC),
        test_paths['late_events'],
    )

    df = spark.createDataFrame(
        [
            (5, 'enwiki', 'Python', 'edit', True, '2026-12-20 10:30:00'),
            (6, 'enwiki', 'Spark', 'edit', True, '2026-12-20 11:30:00'),
            (7, 'enwiki', 'Kafka', 'edit', False, '2026-12-20 12:10:00'),
        ],
        SILVER_SCHEMA,
    ).withColumn('event_timestamp', to_timestamp('event_timestamp'))

    df.write.format('delta').mode('append').save(cdf_silver_path)

    failed_marts = cdf_marts.copy()
    failed_marts['hourly_bot_activity'] = replace(
        cdf_marts['hourly_bot_activity'],
        aggregation_function=Mock(side_effect=RuntimeError('simulated failure')),
    )

    with pytest.raises(RuntimeError, match='simulated'):
        run_cdf_marts(
            spark,
            storage,
            cdf_silver_path,
            failed_marts,
            test_paths['checkpoint_key'],
            datetime(2026, 12, 27, 13, tzinfo=UTC),
            test_paths['late_events'],
        )

    assert load_source_version(storage, test_paths['checkpoint_key']) == (
        0,
        {'finalized_before': '2026-12-20T11:00:00+00:00'},
    )
    assert get_delta_version(spark, cdf_silver_path) == 1
    assert get_delta_version(spark, test_paths['hourly_changes']) == 1
    assert get_delta_version(spark, test_paths['hourly_bot_activity']) == 0
    assert get_delta_version(spark, test_paths['page_edit_counts']) == 0

    le = spark.read.format('delta').load(test_paths['late_events']).select('id', '_commit_version')
    assert le.count() == 1

    row = le.first()
    assert row.id == 5
    assert row._commit_version == 1

    run_cdf_marts(
        spark,
        storage,
        cdf_silver_path,
        cdf_marts,
        test_paths['checkpoint_key'],
        datetime(2026, 12, 27, 13, tzinfo=UTC),
        test_paths['late_events'],
    )

    expected = {
        'hourly_changes': spark.createDataFrame(
            [
                ('enwiki', datetime(2026, 12, 20, 10, 0, tzinfo=UTC), 2),
                ('enwiki', datetime(2026, 12, 20, 11, 0, tzinfo=UTC), 2),
                ('enwiki', datetime(2026, 12, 20, 12, 0, tzinfo=UTC), 1),
                ('dewiki', datetime(2026, 12, 20, 10, 0, tzinfo=UTC), 1),
            ],
            'wiki string, hour timestamp, event_count long',
        ),
        'hourly_bot_activity': spark.createDataFrame(
            [
                ('enwiki', datetime(2026, 12, 20, 10, 0, tzinfo=UTC), 2, 1, 0.5),
                ('enwiki', datetime(2026, 12, 20, 11, 0, tzinfo=UTC), 2, 1, 0.5),
                ('enwiki', datetime(2026, 12, 20, 12, 0, tzinfo=UTC), 1, 0, 0.0),
                ('dewiki', datetime(2026, 12, 20, 10, 0, tzinfo=UTC), 1, 1, 1.0),
            ],
            'wiki string, hour timestamp, event_count long, bot_count long, bot_ratio double',
        ),
        'page_edit_counts': spark.createDataFrame(
            [
                ('enwiki', datetime(2026, 12, 20, 10, 0, tzinfo=UTC), 'Python', 2),
                ('enwiki', datetime(2026, 12, 20, 11, 0, tzinfo=UTC), 'Spark', 2),
                ('enwiki', datetime(2026, 12, 20, 12, 0, tzinfo=UTC), 'Kafka', 1),
                ('dewiki', datetime(2026, 12, 20, 10, 0, tzinfo=UTC), 'Python', 1),
            ],
            'wiki string, hour timestamp, title string, edit_count long',
        ),
    }

    for name, mart in cdf_marts.items():
        path = mart.output_path
        actual = spark.read.format('delta').load(path).select(*expected[name].columns)
        assert (
            actual.exceptAll(expected[name]).count() + expected[name].exceptAll(actual).count() == 0
        )

    assert load_source_version(storage, test_paths['checkpoint_key']) == (
        1,
        {'finalized_before': '2026-12-20T13:00:00+00:00'},
    )

    le = spark.read.format('delta').load(test_paths['late_events']).select('id', '_commit_version')
    assert le.count() == 1

    row = le.first()
    assert row.id == 5
    assert row._commit_version == 1


def test_cdf_missing_gold_table(
    spark: SparkSession,
    storage: S3Storage,
    test_paths: dict[str, str],
    test_prefix: str,
    cdf_silver_path: str,
    cdf_marts: dict[str, CdfMartConfig],
):
    run_cdf_marts(
        spark,
        storage,
        cdf_silver_path,
        cdf_marts,
        test_paths['checkpoint_key'],
        datetime(2026, 12, 27, 11, tzinfo=UTC),
        test_paths['late_events'],
    )

    for key, _ in storage.list_objects(f'{test_prefix.rstrip("/")}/hourly_bot_activity/'):
        storage.delete_object(key)

    assert not DeltaTable.isDeltaTable(spark, test_paths['hourly_bot_activity'])

    with pytest.raises(RuntimeError, match='gold table is missing'):
        run_cdf_marts(
            spark,
            storage,
            cdf_silver_path,
            cdf_marts,
            test_paths['checkpoint_key'],
            datetime(2026, 12, 27, 13, tzinfo=UTC),
            test_paths['late_events'],
        )

    assert load_source_version(storage, test_paths['checkpoint_key']) == (
        0,
        {'finalized_before': '2026-12-20T11:00:00+00:00'},
    )
    assert get_delta_version(spark, cdf_silver_path) == 0
    assert get_delta_version(spark, test_paths['hourly_changes']) == 0
    assert get_delta_version(spark, test_paths['page_edit_counts']) == 0
    assert not DeltaTable.isDeltaTable(spark, test_paths['hourly_bot_activity'])
    assert not DeltaTable.isDeltaTable(spark, test_paths['late_events'])
