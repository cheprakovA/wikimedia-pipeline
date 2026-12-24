from collections.abc import Iterator
from datetime import UTC, datetime
from pathlib import Path
from uuid import uuid4

import pytest
from delta import configure_spark_with_delta_pip
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.functions import to_timestamp

from src.s3_storage import S3Storage, create_s3_client
from src.streaming_silver_to_gold import CdfMartConfig
from src.transformations import (
    aggregate_hourly_bot_activity,
    aggregate_hourly_changes,
    aggregate_page_edit_counts,
    hourly_bot_activity_cdf,
    hourly_changes_cdf,
    page_edit_counts_cdf,
)

SILVER_SCHEMA = """
    id long, wiki string, title string,
    type string, bot boolean, event_timestamp string
"""


@pytest.fixture(scope='package')
def spark() -> Iterator[SparkSession]:
    builder = (
        SparkSession.builder.master('local[2]')
        .appName('WikimediaTest')
        .config('spark.driver.memory', '1g')
        .config('spark.sql.session.timeZone', 'UTC')
        .config('spark.sql.extensions', 'io.delta.sql.DeltaSparkSessionExtension')
        .config(
            'spark.sql.catalog.spark_catalog',
            'org.apache.spark.sql.delta.catalog.DeltaCatalog',
        )
        .config('spark.databricks.delta.snapshotPartitions', '2')
        .config('spark.sql.shuffle.partitions', '2')
        .config('spark.hadoop.fs.s3a.endpoint', 'http://127.0.0.1:8333')
        .config('spark.hadoop.fs.s3a.endpoint.region', 'us-east-1')
        .config('spark.hadoop.fs.s3a.path.style.access', 'true')
        .config('spark.hadoop.fs.s3a.connection.ssl.enabled', 'false')
        .config(
            'spark.hadoop.fs.s3a.aws.credentials.provider',
            'software.amazon.awssdk.auth.credentials.EnvironmentVariableCredentialsProvider',
        )
        .config('spark.sql.sources.parallelPartitionDiscovery.parallelism', '2')
    )

    packages = [
        'org.apache.hadoop:hadoop-aws:3.4.2',
    ]
    session = configure_spark_with_delta_pip(builder, extra_packages=packages).getOrCreate()

    yield session

    session.stop()


@pytest.fixture
def silver_path(spark: SparkSession, tmp_path: Path) -> str:
    silver_df = spark.createDataFrame(
        [
            (
                'enwiki',
                1,
                datetime(2026, 11, 23, 16, 5, tzinfo=UTC),
                'Python',
                'edit',
                False,
            ),
            (
                'enwiki',
                2,
                datetime(2026, 11, 23, 17, 5, tzinfo=UTC),
                'Python',
                'edit',
                True,
            ),
            (
                'ruwiki',
                3,
                datetime(2026, 11, 23, 18, 5, tzinfo=UTC),
                'Scala',
                'edit',
                False,
            ),
            (
                'ruwiki',
                4,
                datetime(2026, 11, 23, 19, 5, tzinfo=UTC),
                'Scala',
                'edit',
                True,
            ),
        ],
        ['wiki', 'id', 'event_timestamp', 'title', 'type', 'bot'],
    )

    df_path = str(tmp_path / 'silver')
    silver_df.write.format('delta').save(df_path)
    return df_path


@pytest.fixture
def storage() -> Iterator[S3Storage]:
    client = create_s3_client()
    yield S3Storage(client, 'wikimedia-tests')
    client.close()


@pytest.fixture
def test_key(storage: S3Storage) -> Iterator[str]:
    key = f'tests/{uuid4().hex}.json'
    yield key
    storage.delete_object(key)


@pytest.fixture
def test_prefix(storage: S3Storage) -> Iterator[str]:
    prefix = f'tests/{uuid4().hex}/'
    yield prefix

    for key, _ in storage.list_objects(prefix):
        storage.delete_object(key)


@pytest.fixture
def initial_df(spark: SparkSession) -> DataFrame:
    return spark.createDataFrame(
        [
            (1, 'enwiki', 'Python', 'edit', False, '2026-12-20 10:05:00'),
            (2, 'enwiki', 'Python', 'edit', True, '2026-12-20 10:15:00'),
            (3, 'enwiki', 'Spark', 'edit', False, '2026-12-20 11:10:00'),
            (4, 'dewiki', 'Python', 'edit', True, '2026-12-20 10:20:00'),
        ],
        SILVER_SCHEMA,
    ).withColumn('event_timestamp', to_timestamp('event_timestamp'))


@pytest.fixture
def increment_df(spark: SparkSession) -> DataFrame:
    return spark.createDataFrame(
        [
            (5, 'enwiki', 'Python', 'edit', True, '2026-12-20 10:30:00'),
            (6, 'enwiki', 'Kafka', 'log', False, '2026-12-20 10:40:00'),
            (7, 'enwiki', 'Spark', 'edit', False, '2026-12-20 12:10:00'),
        ],
        SILVER_SCHEMA,
    ).withColumn('event_timestamp', to_timestamp('event_timestamp'))


@pytest.fixture
def test_paths(test_prefix: str) -> dict[str, str]:
    base_path = f's3a://wikimedia-tests/{test_prefix}'

    return {
        'silver': f'{base_path.removesuffix("/")}/silver',
        'hourly_changes': f'{base_path.removesuffix("/")}/hourly_changes',
        'hourly_bot_activity': f'{base_path.removesuffix("/")}/hourly_bot_activity',
        'page_edit_counts': f'{base_path.removesuffix("/")}/page_edit_counts',
        'late_events': f'{base_path.removesuffix("/")}/late_events',
        'checkpoint_key': f'{test_prefix.removesuffix("/")}/checkpoint.json',
    }


@pytest.fixture
def cdf_marts(test_paths: dict[str, str]) -> dict[str, CdfMartConfig]:
    hourly_condition = 'old_data.wiki = new_data.wiki AND old_data.hour = new_data.hour'

    return {
        'hourly_changes': CdfMartConfig(
            output_path=test_paths['hourly_changes'],
            aggregation_function=hourly_changes_cdf,
            merge_condition=hourly_condition,
            backfill_function=aggregate_hourly_changes,
        ),
        'hourly_bot_activity': CdfMartConfig(
            output_path=test_paths['hourly_bot_activity'],
            aggregation_function=hourly_bot_activity_cdf,
            merge_condition=hourly_condition,
            backfill_function=aggregate_hourly_bot_activity,
        ),
        'page_edit_counts': CdfMartConfig(
            output_path=test_paths['page_edit_counts'],
            aggregation_function=page_edit_counts_cdf,
            merge_condition=(hourly_condition + ' AND old_data.title = new_data.title'),
            backfill_function=aggregate_page_edit_counts,
        ),
    }


@pytest.fixture
def cdf_silver_path(initial_df: DataFrame, test_paths: dict[str, str]) -> str:
    path = test_paths['silver']

    initial_df.write.format('delta').option('delta.enableChangeDataFeed', 'true').save(path)

    return path
