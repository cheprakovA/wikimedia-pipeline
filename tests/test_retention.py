from datetime import UTC, datetime, timedelta
from unittest.mock import MagicMock, patch

import pytest
from delta import DeltaTable
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.functions import col, to_timestamp

from src.manifest import get_delta_version, load_source_version, save_source_version
from src.retention import (
    SilverVersionMismatchError,
    apply_silver_retention,
    cleanup_raw_files,
    is_cdf_checkpoint_fully_consumed,
)
from src.s3_storage import S3Storage
from src.stages import vacuum_stage
from tests.conftest import SILVER_SCHEMA


def test_cleanup_raw_files():
    now = datetime.now(UTC)

    objects = [
        ('event_old.jsonl', now - timedelta(days=10)),
        ('event_new.jsonl', now - timedelta(days=1)),
        ('event_unprocessed.jsonl', now - timedelta(days=10)),
        ('other.txt', now - timedelta(days=10)),
    ]

    storage_mock = MagicMock(spec=S3Storage)
    storage_mock.list_objects.return_value = objects

    storage_mock.read_json.return_value = {
        'processed_files': ['event_old.jsonl', 'event_new.jsonl', 'other.txt']
    }

    assert cleanup_raw_files(storage_mock, 'test_prefix', 'test_key') == 1

    storage_mock.delete_object.assert_called_once_with('event_old.jsonl')
    storage_mock.list_objects.assert_called_once_with('test_prefix')
    storage_mock.read_json.assert_called_once_with('test_key')


@pytest.mark.parametrize(
    ('version', 'params', 'append_data', 'expected_error', 'error_match'),
    [
        (None, {}, False, ValueError, 'missing'),
        (0, {}, False, ValueError, 'missing'),
        (
            0,
            {'finalized_before': '2026-12-20T11:00:00+00:00'},
            True,
            SilverVersionMismatchError,
            'ahead of checkpoint',
        ),
        (
            1,
            {'finalized_before': '2026-12-20T11:00:00+00:00'},
            False,
            RuntimeError,
            'behind checkpoint',
        ),
    ],
    ids=[
        'missing_checkpoint',
        'missing_finalization_boundary',
        'silver_ahead_of_checkpoint',
        'silver_behind_checkpoint',
    ],
)
def test_silver_retention_invalid_checkpoint(
    spark,
    storage,
    test_paths,
    cdf_silver_path,
    initial_df,
    version,
    params,
    append_data,
    expected_error,
    error_match,
):
    gold_paths = [
        test_paths['hourly_changes'],
        test_paths['hourly_bot_activity'],
        test_paths['page_edit_counts'],
    ]

    if version is not None:
        save_source_version(storage, test_paths['checkpoint_key'], version, **params)

    if append_data:
        (
            initial_df.withColumn('id', col('id') + 100)
            .write.format('delta')
            .mode('append')
            .save(cdf_silver_path)
        )

    version_before = get_delta_version(spark, cdf_silver_path)
    checkpoint_before = load_source_version(storage, test_paths['checkpoint_key'])

    with pytest.raises(expected_error, match=error_match) as exc_info:
        apply_silver_retention(
            spark, storage, cdf_silver_path, test_paths['checkpoint_key'], gold_paths
        )

    assert exc_info.type is expected_error
    assert get_delta_version(spark, cdf_silver_path) == version_before
    assert load_source_version(storage, test_paths['checkpoint_key']) == checkpoint_before


def test_silver_retention(
    spark: SparkSession,
    storage: S3Storage,
    test_paths: dict[str, str],
    cdf_silver_path: str,
    initial_df: str,
):
    gold_paths = [
        test_paths['hourly_changes'],
        test_paths['hourly_bot_activity'],
        test_paths['page_edit_counts'],
    ]

    for path in gold_paths:
        spark.range(1).write.format('delta').save(path)

    boundary_df = spark.createDataFrame(
        [
            (5, 'enwiki', 'Kafka', 'edit', False, '2026-12-20 11:00:00'),
        ],
        SILVER_SCHEMA,
    ).withColumn('event_timestamp', to_timestamp('event_timestamp'))

    boundary_df.write.format('delta').mode('append').save(cdf_silver_path)

    params = {'finalized_before': '2026-12-20T11:00:00+00:00'}

    save_source_version(
        storage,
        test_paths['checkpoint_key'],
        1,
        **params,
    )

    apply_silver_retention(
        spark,
        storage,
        cdf_silver_path,
        test_paths['checkpoint_key'],
        gold_paths,
    )

    expected = initial_df.filter(col('id') == 3).unionByName(boundary_df)
    actual = spark.read.format('delta').load(cdf_silver_path).select(*expected.columns)

    assert actual.exceptAll(expected).count() == 0
    assert expected.exceptAll(actual).count() == 0

    assert get_delta_version(spark, cdf_silver_path) == 2
    assert load_source_version(storage, test_paths['checkpoint_key']) == (1, params)


def test_silver_retention_missing_gold_table(
    spark,
    storage,
    test_paths,
    cdf_silver_path,
    initial_df,
):
    params = {'finalized_before': '2026-12-20T11:00:00+00:00'}

    gold_paths = [
        test_paths['hourly_changes'],
        test_paths['hourly_bot_activity'],
        test_paths['page_edit_counts'],
    ]

    # Create only two Gold tables.
    for path in gold_paths[:2]:
        spark.range(1).write.format('delta').save(path)

    assert not DeltaTable.isDeltaTable(spark, gold_paths[2])

    save_source_version(storage, test_paths['checkpoint_key'], 0, **params)

    with pytest.raises(RuntimeError, match='gold table is missing or invalid') as exc_info:
        apply_silver_retention(
            spark=spark,
            storage=storage,
            silver_path=cdf_silver_path,
            checkpoint_key=test_paths['checkpoint_key'],
            gold_paths=gold_paths,
        )

    assert exc_info.type is RuntimeError
    assert gold_paths[2] in str(exc_info.value)

    assert get_delta_version(spark, cdf_silver_path) == 0
    assert load_source_version(storage, test_paths['checkpoint_key']) == (0, params)

    actual = spark.read.format('delta').load(cdf_silver_path).select(*initial_df.columns)

    assert actual.exceptAll(initial_df).count() == 0
    assert initial_df.exceptAll(actual).count() == 0


@pytest.mark.parametrize(
    ('silver_version', 'checkpoint', 'expected'),
    [
        (0, None, False),
        (0, 0, True),
        (1, 0, False),
        (0, 1, False),
    ],
)
def test_is_cdf_checkpoint_fully_consumed(
    spark: SparkSession,
    storage: S3Storage,
    cdf_silver_path: str,
    test_paths: dict[str, str],
    increment_df: DataFrame,
    silver_version: int,
    checkpoint: int | None,
    expected: bool,
):
    if silver_version == 1:
        increment_df.write.format('delta').mode('append').save(cdf_silver_path)
    if checkpoint is not None:
        save_source_version(storage, test_paths['checkpoint_key'], checkpoint)

    result = is_cdf_checkpoint_fully_consumed(
        spark, storage, cdf_silver_path, test_paths['checkpoint_key']
    )

    assert result is expected


@pytest.mark.parametrize(
    ('bronze_consumed', 'silver_consumed', 'late_events_exists', 'vacuum_calls'),
    [
        (False, True, False, 0),
        (True, False, False, 0),
        (False, False, False, 0),
        (True, True, False, 7),
        (True, True, True, 8),
    ],
)
def test_vacuum_stage_run_condidions(
    bronze_consumed: bool,
    silver_consumed: bool,
    late_events_exists: bool,
    vacuum_calls: int,
):
    with (
        patch.object(vacuum_stage, 'create_spark_session') as create_spark,
        patch.object(vacuum_stage, 'create_s3_client'),
        patch.object(vacuum_stage, 'S3Storage'),
        patch.object(
            vacuum_stage,
            'is_checkpoint_fully_consumed',
            return_value=bronze_consumed,
        ),
        patch.object(
            vacuum_stage,
            'is_cdf_checkpoint_fully_consumed',
            return_value=silver_consumed,
        ),
        patch.object(vacuum_stage, 'DeltaTable') as delta_table,
        patch.object(vacuum_stage, 'vacuum_delta_table') as vacuum,
    ):
        spark = create_spark.return_value

        delta_table.isDeltaTable.side_effect = lambda _, path: (
            late_events_exists if path == vacuum_stage.LATE_EVENTS_DATA_S3_PATH else True
        )

        vacuum_stage.run()

        assert vacuum.call_count == vacuum_calls
        spark.stop.assert_called_once_with()


def test_vacuum_missing_gold_table():
    with (
        patch.object(vacuum_stage, 'create_spark_session') as create_spark,
        patch.object(vacuum_stage, 'create_s3_client'),
        patch.object(vacuum_stage, 'S3Storage'),
        patch.object(
            vacuum_stage,
            'is_checkpoint_fully_consumed',
            return_value=True,
        ),
        patch.object(
            vacuum_stage,
            'is_cdf_checkpoint_fully_consumed',
            return_value=True,
        ),
        patch.object(vacuum_stage, 'DeltaTable') as delta_table,
        patch.object(vacuum_stage, 'vacuum_delta_table') as vacuum,
    ):
        spark = create_spark.return_value

        delta_table.isDeltaTable.side_effect = lambda _, path: (
            path != vacuum_stage.GOLD_CDF_DATA_S3_PATH + '/hourly_changes'
        )

        with pytest.raises(ValueError, match='invalid delta table'):
            vacuum_stage.run()

        vacuum.assert_not_called()
        spark.stop.assert_called_once_with()
