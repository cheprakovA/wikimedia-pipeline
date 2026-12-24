from datetime import UTC, datetime

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, monotonically_increasing_id, to_timestamp

from src.bronze_to_silver import BRONZE_SCHEMA
from src.transformations import (
    aggregate_hourly_bot_activity,
    aggregate_hourly_changes,
    aggregate_top_edited_pages,
    detect_activity_spikes,
    extract_late_events,
    hourly_bot_activity_cdf,
    hourly_changes_cdf,
    page_edit_counts_cdf,
    split_cdf_by_finalization,
    transform_bronze_to_silver,
)


def test_transform_bronze_to_silver(spark: SparkSession):
    bronze_df = spark.read.schema(BRONZE_SCHEMA).json('tests/fixtures/events.jsonl')
    silver_df = transform_bronze_to_silver(bronze_df)

    assert silver_df.count() == 2
    assert silver_df.count() == silver_df.distinct().count()


def test_aggregate_hourly_changes(spark: SparkSession):
    silver_df = spark.createDataFrame(
        [
            (datetime(2026, 11, 23, 16, 5, tzinfo=UTC), 'enwiki'),
            (datetime(2026, 11, 23, 16, 15, tzinfo=UTC), 'enwiki'),
            (datetime(2026, 11, 23, 16, 35, tzinfo=UTC), 'ruwiki'),
            (datetime(2026, 11, 23, 17, 5, tzinfo=UTC), 'enwiki'),
        ],
        ['event_timestamp', 'wiki'],
    )

    aggregated_df = aggregate_hourly_changes(silver_df)

    expected_df = spark.createDataFrame(
        [
            (datetime(2026, 11, 23, 16, tzinfo=UTC), 'enwiki', 2),
            (datetime(2026, 11, 23, 16, tzinfo=UTC), 'ruwiki', 1),
            (datetime(2026, 11, 23, 17, tzinfo=UTC), 'enwiki', 1),
        ],
        ['hour', 'wiki', 'event_count'],
    )

    assert aggregated_df.exceptAll(expected_df).count() == 0
    assert expected_df.exceptAll(aggregated_df).count() == 0


def test_aggregate_hourly_bot_activity(spark: SparkSession):
    silver_df = spark.createDataFrame(
        [
            (datetime(2026, 11, 23, 16, 5, tzinfo=UTC), 'enwiki', False),
            (datetime(2026, 11, 23, 16, 15, tzinfo=UTC), 'enwiki', True),
            (datetime(2026, 11, 23, 16, 25, tzinfo=UTC), 'enwiki', False),
            (datetime(2026, 11, 23, 16, 35, tzinfo=UTC), 'enwiki', True),
            (datetime(2026, 11, 23, 16, 45, tzinfo=UTC), 'enwiki', True),
            (datetime(2026, 11, 23, 16, 5, tzinfo=UTC), 'ruwiki', True),
            (datetime(2026, 11, 23, 16, 15, tzinfo=UTC), 'ruwiki', False),
            (datetime(2026, 11, 23, 16, 35, tzinfo=UTC), 'ruwiki', True),
            (datetime(2026, 11, 23, 17, 5, tzinfo=UTC), 'enwiki', True),
            (datetime(2026, 11, 23, 17, 15, tzinfo=UTC), 'enwiki', True),
        ],
        ['event_timestamp', 'wiki', 'bot'],
    )

    aggregated_df = aggregate_hourly_bot_activity(silver_df)

    expected_df = spark.createDataFrame(
        [
            (datetime(2026, 11, 23, 16, tzinfo=UTC), 'enwiki', 5, 3, 3 / 5),
            (datetime(2026, 11, 23, 16, tzinfo=UTC), 'ruwiki', 3, 2, 2 / 3),
            (datetime(2026, 11, 23, 17, tzinfo=UTC), 'enwiki', 2, 2, 2 / 2),
        ],
        ['hour', 'wiki', 'event_count', 'bot_count', 'bot_ratio'],
    )

    assert aggregated_df.exceptAll(expected_df).count() == 0
    assert expected_df.exceptAll(aggregated_df).count() == 0


def test_aggregate_top_edited_pages(spark: SparkSession):
    silver_df = spark.createDataFrame(
        [
            ('enwiki', 'Python', 'edit'),
            ('enwiki', 'Python', 'no_edit'),
            ('enwiki', 'Python', 'edit'),
            ('enwiki', 'Python', 'edit'),
            ('enwiki', 'Spark', 'edit'),
            ('enwiki', 'Spark', 'edit'),
            ('enwiki', 'Kafka', 'edit'),
            ('ruwiki', 'Москва', 'edit'),
            ('ruwiki', 'Москва', 'edit'),
            ('ruwiki', 'Казань', 'edit'),
            ('ruwiki', 'Казань', 'edit'),
            ('ruwiki', 'Самара', 'edit'),
            ('ruwiki', 'Самара', 'edit'),
        ],
        ['wiki', 'title', 'type'],
    )

    aggregated_df = aggregate_top_edited_pages(silver_df, top_n=2)

    aggregated_df.show(truncate=False)

    expected_df = spark.createDataFrame(
        [
            ('enwiki', 'Python', 3, 1),
            ('enwiki', 'Spark', 2, 2),
            ('ruwiki', 'Казань', 2, 1),
            ('ruwiki', 'Москва', 2, 2),
        ],
        ['wiki', 'title', 'edit_count', 'rank'],
    )

    assert aggregated_df.exceptAll(expected_df).count() == 0
    assert expected_df.exceptAll(aggregated_df).count() == 0


def test_detect_activity_spikes(spark: SparkSession):
    hourly_df = spark.createDataFrame(
        [
            (datetime(2026, 11, 23, 3, tzinfo=UTC), 'enwiki', 2),
            (datetime(2026, 11, 23, 4, tzinfo=UTC), 'ruwiki', 10),
            (datetime(2026, 11, 23, 5, tzinfo=UTC), 'ruwiki', 13),
            (datetime(2026, 11, 23, 6, tzinfo=UTC), 'enwiki', 2),
            (datetime(2026, 11, 23, 7, tzinfo=UTC), 'enwiki', 5),
            (datetime(2026, 11, 23, 8, tzinfo=UTC), 'enwiki', 6),
            (datetime(2026, 11, 23, 10, tzinfo=UTC), 'ruwiki', 50),
            (datetime(2026, 11, 23, 14, tzinfo=UTC), 'enwiki', 17),
            (datetime(2026, 11, 23, 15, tzinfo=UTC), 'ruwiki', 4),
            (datetime(2026, 11, 23, 16, tzinfo=UTC), 'enwiki', 94),
            (datetime(2026, 11, 23, 22, tzinfo=UTC), 'enwiki', 18),
        ],
        ['hour', 'wiki', 'event_count'],
    )

    aggregated_df = detect_activity_spikes(hourly_df)

    expected_df = spark.createDataFrame(
        [
            (datetime(2026, 11, 23, 3, tzinfo=UTC), 'enwiki', 2, None, False),
            (datetime(2026, 11, 23, 6, tzinfo=UTC), 'enwiki', 2, 2.0, False),
            (datetime(2026, 11, 23, 7, tzinfo=UTC), 'enwiki', 5, 2.0, True),
            (datetime(2026, 11, 23, 8, tzinfo=UTC), 'enwiki', 6, 3.0, False),
            (datetime(2026, 11, 23, 14, tzinfo=UTC), 'enwiki', 17, 13 / 3, True),
            (datetime(2026, 11, 23, 16, tzinfo=UTC), 'enwiki', 94, 28 / 3, True),
            (datetime(2026, 11, 23, 22, tzinfo=UTC), 'enwiki', 18, 39.0, False),
            (datetime(2026, 11, 23, 4, tzinfo=UTC), 'ruwiki', 10, None, False),
            (datetime(2026, 11, 23, 5, tzinfo=UTC), 'ruwiki', 13, 10.0, False),
            (datetime(2026, 11, 23, 10, tzinfo=UTC), 'ruwiki', 50, 11.5, True),
            (datetime(2026, 11, 23, 15, tzinfo=UTC), 'ruwiki', 4, 73 / 3, False),
        ],
        ['hour', 'wiki', 'event_count', 'avg_previous', 'is_spike'],
    )

    assert aggregated_df.exceptAll(expected_df).count() == 0
    assert expected_df.exceptAll(aggregated_df).count() == 0


def test_hourly_changes_cdf(spark: SparkSession):
    silver_cdf = spark.createDataFrame(
        [
            ('enwiki', '2026-12-20 10:15:00', 'insert'),
            ('enwiki', '2026-12-20 11:20:00', 'insert'),
            ('enwiki', '2026-12-20 11:30:00', 'insert'),
            ('dewiki', '2026-12-20 12:10:00', 'delete'),
        ],
        'wiki string, event_timestamp string, _change_type string',
    ).withColumn('event_timestamp', to_timestamp('event_timestamp'))

    silver_snapshot = (
        spark.createDataFrame(
            [
                ('enwiki', '2026-12-20 10:15:00'),
                ('enwiki', '2026-12-20 11:05:00'),
                ('enwiki', '2026-12-20 11:20:00'),
                ('enwiki', '2026-12-20 11:30:00'),
                ('enwiki', '2026-12-20 13:45:00'),
                ('dewiki', '2026-12-20 11:10:00'),
            ],
            'wiki string, event_timestamp string',
        )
        .withColumn('event_timestamp', to_timestamp('event_timestamp'))
        .withColumn('id', monotonically_increasing_id())
    )

    expected = spark.createDataFrame(
        [
            ('enwiki', '2026-12-20 10:00:00', 1),
            ('enwiki', '2026-12-20 11:00:00', 3),
            ('dewiki', '2026-12-20 12:00:00', 0),
        ],
        'wiki string, hour string, event_count long',
    ).withColumn('hour', to_timestamp('hour'))

    actual = hourly_changes_cdf(silver_cdf, silver_snapshot).select('wiki', 'hour', 'event_count')

    actual.show()

    assert actual.exceptAll(expected).count() == 0
    assert expected.exceptAll(actual).count() == 0


def test_hourly_bot_activity_cdf(spark: SparkSession):
    silver_cdf = spark.createDataFrame(
        [
            ('enwiki', '2026-12-20 10:15:00', True, 'insert'),
            ('enwiki', '2026-12-20 11:20:00', False, 'insert'),
            ('enwiki', '2026-12-20 11:30:00', None, 'insert'),
            ('dewiki', '2026-12-20 12:10:00', True, 'delete'),
            ('frwiki', '2026-12-20 10:25:00', False, 'insert'),
        ],
        'wiki string, event_timestamp string, bot boolean, _change_type string',
    ).withColumn('event_timestamp', to_timestamp('event_timestamp'))

    silver_snapshot = (
        spark.createDataFrame(
            [
                ('enwiki', '2026-12-20 10:15:00', True),
                ('enwiki', '2026-12-20 11:05:00', True),
                ('enwiki', '2026-12-20 11:20:00', False),
                ('enwiki', '2026-12-20 11:30:00', None),
                ('enwiki', '2026-12-20 11:45:00', True),
                ('enwiki', '2026-12-20 13:45:00', True),
                ('dewiki', '2026-12-20 11:10:00', False),
                ('frwiki', '2026-12-20 10:25:00', False),
            ],
            'wiki string, event_timestamp string, bot boolean',
        )
        .withColumn('event_timestamp', to_timestamp('event_timestamp'))
        .withColumn('id', monotonically_increasing_id())
    )

    expected = spark.createDataFrame(
        [
            ('enwiki', '2026-12-20 10:00:00', 1, 1, 1.0),
            ('enwiki', '2026-12-20 11:00:00', 4, 2, 0.5),
            ('dewiki', '2026-12-20 12:00:00', 0, 0, None),
            ('frwiki', '2026-12-20 10:00:00', 1, 0, 0.0),
        ],
        'wiki string, hour string, event_count long, bot_count long, bot_ratio double',
    ).withColumn('hour', to_timestamp('hour'))

    actual = hourly_bot_activity_cdf(silver_cdf, silver_snapshot).select(
        'wiki', 'hour', 'event_count', 'bot_count', 'bot_ratio'
    )

    actual.show()

    assert actual.exceptAll(expected).count() == 0
    assert expected.exceptAll(actual).count() == 0


def test_page_edit_counts_cdf(spark: SparkSession):
    silver_cdf = spark.createDataFrame(
        [
            ('enwiki', 'Python', '2026-12-20 10:15:00', 'edit', 'insert'),
            ('enwiki', 'Python', '2026-12-20 10:25:00', 'edit', 'insert'),
            ('enwiki', 'Spark', '2026-12-20 11:10:00', 'edit', 'delete'),
            ('dewiki', 'Python', '2026-12-20 10:30:00', 'edit', 'insert'),
            ('enwiki', 'Kafka', '2026-12-20 10:40:00', 'log', 'insert'),
            ('enwiki', 'Scala', '2026-12-20 12:10:00', 'edit', 'update_preimage'),
            ('enwiki', 'Scala', '2026-12-20 12:10:00', 'log', 'update_postimage'),
        ],
        'wiki string, title string, event_timestamp string, type string, _change_type string',
    ).withColumn('event_timestamp', to_timestamp('event_timestamp'))

    silver_snapshot = (
        spark.createDataFrame(
            [
                ('enwiki', 'Python', '2026-12-20 10:05:00', 'edit'),
                ('enwiki', 'Python', '2026-12-20 10:15:00', 'edit'),
                ('enwiki', 'Python', '2026-12-20 10:25:00', 'edit'),
                ('enwiki', 'Python', '2026-12-20 10:35:00', 'log'),
                ('enwiki', 'Python', '2026-12-20 11:15:00', 'edit'),
                ('dewiki', 'Python', '2026-12-20 10:30:00', 'edit'),
                ('enwiki', 'Spark', '2026-12-20 11:20:00', 'log'),
                ('enwiki', 'Kafka', '2026-12-20 10:40:00', 'log'),
                ('enwiki', 'Scala', '2026-12-20 12:10:00', 'log'),
                ('enwiki', 'Delta Lake', '2026-12-20 10:50:00', 'edit'),
            ],
            'wiki string, title string, event_timestamp string, type string',
        )
        .withColumn('event_timestamp', to_timestamp('event_timestamp'))
        .withColumn('id', monotonically_increasing_id())
    )

    expected = spark.createDataFrame(
        [
            ('enwiki', '2026-12-20 10:00:00', 'Python', 3),
            ('dewiki', '2026-12-20 10:00:00', 'Python', 1),
            ('enwiki', '2026-12-20 11:00:00', 'Spark', 0),
            ('enwiki', '2026-12-20 12:00:00', 'Scala', 0),
        ],
        'wiki string, hour string, title string, edit_count long',
    ).withColumn('hour', to_timestamp('hour'))

    actual = page_edit_counts_cdf(silver_cdf, silver_snapshot).select(
        'wiki', 'hour', 'title', 'edit_count'
    )

    actual.show()

    assert actual.exceptAll(expected).count() == 0
    assert expected.exceptAll(actual).count() == 0


def test_split_cdf_by_finalization(spark: SparkSession):
    finalized_before = datetime(2026, 12, 17, 10, tzinfo=UTC)
    schema = 'id long, event_timestamp string'

    df = spark.createDataFrame(
        [
            (1, '2026-12-17 09:59:59'),
            (2, '2026-12-17 10:00:00'),
            (3, '2026-12-17 10:00:01'),
            (4, '2026-12-16 15:30:00'),
        ],
        schema,
    ).withColumn('event_timestamp', to_timestamp(col('event_timestamp')))

    open_events, closed_events = split_cdf_by_finalization(df, finalized_before)

    assert sorted(row.id for row in open_events.select('id').collect()) == [2, 3]
    assert sorted(row.id for row in closed_events.select('id').collect()) == [1, 4]


def test_extract_late_events(spark: SparkSession):
    df = spark.createDataFrame(
        [
            (1, 'enwiki', 'insert', 10, '2026-12-24 10:15:00'),
            (2, 'enwiki', 'delete', 11, '2026-12-24 10:15:00'),
            (3, 'dewiki', 'update_preimage', 12, '2026-12-24 10:15:00'),
            (3, 'dewiki', 'update_postimage', 12, '2026-12-24 10:15:00'),
            (4, 'dewiki', 'insert', 13, '2026-12-24 10:15:00'),
        ],
        'id long, wiki string, _change_type string, _commit_version long, _commit_timestamp string',
    ).withColumn('_commit_timestamp', to_timestamp('_commit_timestamp'))

    expected = spark.createDataFrame(
        [
            (1, 'enwiki', 10, '2026-12-24 10:15:00'),
            (4, 'dewiki', 13, '2026-12-24 10:15:00'),
        ],
        'id long, wiki string, _commit_version long, _commit_timestamp string',
    ).withColumn('_commit_timestamp', to_timestamp('_commit_timestamp'))

    actual = extract_late_events(df)

    assert actual.schema == expected.schema
    assert actual.exceptAll(expected).count() + expected.exceptAll(actual).count() == 0
