from datetime import datetime, timezone
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql.functions import col

from src.manifest import get_delta_version
from src.s3_storage import S3Storage
from src.transformations import (transform_bronze_to_silver, 
                                 aggregate_hourly_changes, 
                                 aggregate_hourly_bot_activity,
                                 aggregate_top_edited_pages,
                                 detect_activity_spikes)
from src.bronze_to_silver import run_pipeline, BRONZE_SCHEMA


def test_transform_bronze_to_silver(spark: SparkSession):
    bronze_df = spark.read.schema(BRONZE_SCHEMA).json('tests/fixtures/events.jsonl')
    silver_df = transform_bronze_to_silver(bronze_df)

    assert silver_df.count() == 2
    assert silver_df.count() == silver_df.distinct().count()


def test_write_read_parquet(spark: SparkSession, tmp_path: Path):
    bronze_df = spark.read.schema(BRONZE_SCHEMA).json('tests/fixtures/events.jsonl')
    silver_df = transform_bronze_to_silver(bronze_df).cache()

    output_path = str(tmp_path / 'recent_changes')

    silver_df.write \
        .mode('overwrite') \
        .parquet(output_path)

    restored_df = spark.read.parquet(output_path)

    assert silver_df.count() == restored_df.count()
    assert silver_df.schema == restored_df.schema

    assert silver_df.exceptAll(restored_df).count() == 0
    assert restored_df.exceptAll(silver_df).count() == 0

    silver_df.unpersist()


def test_pipeline_idempotency(
    storage: S3Storage, spark: SparkSession, 
    tmp_path: Path, test_prefix: str, test_key: str
):
    spark.sparkContext.setLogLevel('ERROR')

    input_path = Path('tests', 'fixtures', 'events.jsonl')

    storage.upload_local_file(input_path, test_prefix + input_path.name)

    output_path = str(tmp_path / 'recent_changes')
    deltas = []
    versions = []

    for _ in range(2):
        run_pipeline(storage, spark, test_prefix, output_path, test_key)
        versions.append(get_delta_version(spark, output_path))
        deltas.append(
            spark.read.format('delta')
                .option('versionAsOf', versions[-1])
                .load(output_path)
        )
            
    assert versions[0] == versions[1]

    restored_df = spark.read.format('delta').load(output_path)
    unique_count = restored_df.select(col('wiki'), col('id')).distinct().count()

    assert restored_df.count() == 2
    assert unique_count == 2

    assert deltas[0].exceptAll(deltas[1]).count() == 0


def test_aggregate_hourly_changes(spark: SparkSession):
    silver_df = spark.createDataFrame(
        [
            (datetime(2026, 11, 23, 16, 5, tzinfo=timezone.utc), 'enwiki'), 
            (datetime(2026, 11, 23, 16, 15, tzinfo=timezone.utc), 'enwiki'),
            (datetime(2026, 11, 23, 16, 35, tzinfo=timezone.utc), 'ruwiki'),
            (datetime(2026, 11, 23, 17, 5, tzinfo=timezone.utc), 'enwiki'),
        ], ['event_timestamp', 'wiki'])

    aggregated_df = aggregate_hourly_changes(silver_df)

    expected_df = spark.createDataFrame(
        [
            (datetime(2026, 11, 23, 16, tzinfo=timezone.utc), 'enwiki', 2),
            (datetime(2026, 11, 23, 16, tzinfo=timezone.utc), 'ruwiki', 1),
            (datetime(2026, 11, 23, 17, tzinfo=timezone.utc), 'enwiki', 1),
        ], ['hour', 'wiki', 'event_count'])

    assert aggregated_df.exceptAll(expected_df).count() == 0
    assert expected_df.exceptAll(aggregated_df).count() == 0


def test_aggregate_hourly_bot_activity(spark: SparkSession):
    silver_df = spark.createDataFrame(
        [
            (datetime(2026, 11, 23, 16, 5, tzinfo=timezone.utc),  'enwiki', False), 
            (datetime(2026, 11, 23, 16, 15, tzinfo=timezone.utc), 'enwiki', True),
            (datetime(2026, 11, 23, 16, 25, tzinfo=timezone.utc), 'enwiki', False),
            (datetime(2026, 11, 23, 16, 35, tzinfo=timezone.utc), 'enwiki', True),
            (datetime(2026, 11, 23, 16, 45, tzinfo=timezone.utc), 'enwiki', True),
            (datetime(2026, 11, 23, 16, 5, tzinfo=timezone.utc),  'ruwiki', True),
            (datetime(2026, 11, 23, 16, 15, tzinfo=timezone.utc), 'ruwiki', False),
            (datetime(2026, 11, 23, 16, 35, tzinfo=timezone.utc), 'ruwiki', True),
            (datetime(2026, 11, 23, 17, 5, tzinfo=timezone.utc),  'enwiki', True),
            (datetime(2026, 11, 23, 17, 15, tzinfo=timezone.utc), 'enwiki', True),
        ], ['event_timestamp', 'wiki', 'bot'])

    aggregated_df = aggregate_hourly_bot_activity(silver_df)

    expected_df = spark.createDataFrame(
        [
            (datetime(2026, 11, 23, 16, tzinfo=timezone.utc), 'enwiki', 5, 3, 3/5),
            (datetime(2026, 11, 23, 16, tzinfo=timezone.utc), 'ruwiki', 3, 2, 2/3),
            (datetime(2026, 11, 23, 17, tzinfo=timezone.utc), 'enwiki', 2, 2, 2/2),
        ], ['hour', 'wiki', 'event_count', 'bot_count', 'bot_ratio'])

    assert aggregated_df.exceptAll(expected_df).count() == 0
    assert expected_df.exceptAll(aggregated_df).count() == 0


def test_aggregate_top_edited_pages(spark: SparkSession):
    silver_df = spark.createDataFrame(
        [
            ('enwiki', 'Python', 'edit'), 
            ('enwiki', 'Python', 'no_edit'),
            ('enwiki', 'Python', 'edit'),
            ('enwiki', 'Python', 'edit'),
            ('enwiki', 'Spark' , 'edit'),
            ('enwiki', 'Spark' , 'edit'),
            ('enwiki', 'Kafka' , 'edit'),
            ('ruwiki', 'Москва', 'edit'),
            ('ruwiki', 'Москва', 'edit'),
            ('ruwiki', 'Казань', 'edit'),
            ('ruwiki', 'Казань', 'edit'),
            ('ruwiki', 'Самара', 'edit'),
            ('ruwiki', 'Самара', 'edit'),
        ], ['wiki', 'title', 'type'])

    aggregated_df = aggregate_top_edited_pages(silver_df, top_n=2)

    aggregated_df.show(truncate=False)

    expected_df = spark.createDataFrame(
        [
            ('enwiki', 'Python', 3, 1),
            ('enwiki', 'Spark', 2, 2),
            ('ruwiki', 'Казань', 2, 1),
            ('ruwiki', 'Москва', 2, 2),
        ], ['wiki', 'title', 'edit_count', 'rank']
    )

    assert aggregated_df.exceptAll(expected_df).count() == 0
    assert expected_df.exceptAll(aggregated_df).count() == 0
    

def test_detect_activity_spikes(spark: SparkSession):
    hourly_df = spark.createDataFrame(
        [
            (datetime(2026, 11, 23, 3, tzinfo=timezone.utc), 'enwiki', 2),
            (datetime(2026, 11, 23, 4, tzinfo=timezone.utc), 'ruwiki', 10),
            (datetime(2026, 11, 23, 5, tzinfo=timezone.utc), 'ruwiki', 13),
            (datetime(2026, 11, 23, 6, tzinfo=timezone.utc), 'enwiki', 2),
            (datetime(2026, 11, 23, 7, tzinfo=timezone.utc), 'enwiki', 5),
            (datetime(2026, 11, 23, 8, tzinfo=timezone.utc), 'enwiki', 6),
            (datetime(2026, 11, 23, 10, tzinfo=timezone.utc), 'ruwiki', 50),
            (datetime(2026, 11, 23, 14, tzinfo=timezone.utc), 'enwiki', 17),
            (datetime(2026, 11, 23, 15, tzinfo=timezone.utc), 'ruwiki', 4),
            (datetime(2026, 11, 23, 16, tzinfo=timezone.utc), 'enwiki', 94),
            (datetime(2026, 11, 23, 22, tzinfo=timezone.utc), 'enwiki', 18),
        ], ['hour', 'wiki', 'event_count']
    )

    aggregated_df = detect_activity_spikes(hourly_df)

    expected_df = spark.createDataFrame(
        [
            (datetime(2026, 11, 23, 3, tzinfo=timezone.utc), 'enwiki', 2, None, False),
            (datetime(2026, 11, 23, 6, tzinfo=timezone.utc), 'enwiki', 2, 2.0, False),
            (datetime(2026, 11, 23, 7, tzinfo=timezone.utc), 'enwiki', 5, 2.0, True),
            (datetime(2026, 11, 23, 8, tzinfo=timezone.utc), 'enwiki', 6, 3.0, False),
            (datetime(2026, 11, 23, 14, tzinfo=timezone.utc), 'enwiki', 17, 13 / 3, True),
            (datetime(2026, 11, 23, 16, tzinfo=timezone.utc), 'enwiki', 94, 28 / 3, True),
            (datetime(2026, 11, 23, 22, tzinfo=timezone.utc), 'enwiki', 18, 39.0, False),
            (datetime(2026, 11, 23, 4, tzinfo=timezone.utc), 'ruwiki', 10, None, False),
            (datetime(2026, 11, 23, 5, tzinfo=timezone.utc), 'ruwiki', 13, 10.0, False),
            (datetime(2026, 11, 23, 10, tzinfo=timezone.utc), 'ruwiki', 50, 11.5, True),
            (datetime(2026, 11, 23, 15, tzinfo=timezone.utc), 'ruwiki', 4, 73 / 3, False),
        ], ['hour', 'wiki', 'event_count', 'avg_previous', 'is_spike']
    )

    assert aggregated_df.exceptAll(expected_df).count() == 0
    assert expected_df.exceptAll(aggregated_df).count() == 0
