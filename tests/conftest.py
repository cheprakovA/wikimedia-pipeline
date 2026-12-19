import os
from uuid import uuid4
import pytest
from pathlib import Path
from datetime import datetime, timezone

from delta import configure_spark_with_delta_pip
from pyspark.sql import SparkSession

from src.s3_storage import create_s3_client, S3Storage


@pytest.fixture(scope='package')
def spark():
    builder = (
        SparkSession.builder
            .master('local[2]')
            .appName('WikimediaTest')
            .config('spark.driver.memory', '1g')
            .config('spark.sql.session.timeZone', 'UTC')
            .config('spark.sql.extensions',
                    'io.delta.sql.DeltaSparkSessionExtension')
            .config('spark.sql.catalog.spark_catalog',
                    'org.apache.spark.sql.delta.catalog.DeltaCatalog')
            .config('spark.databricks.delta.snapshotPartitions', '2')
            .config('spark.sql.shuffle.partitions', '2')
            .config('spark.hadoop.fs.s3a.endpoint', 'http://127.0.0.1:8333')
            .config('spark.hadoop.fs.s3a.endpoint.region', 'us-east-1')
            .config('spark.hadoop.fs.s3a.path.style.access', 'true')
            .config('spark.hadoop.fs.s3a.connection.ssl.enabled', 'false')
            .config(
                'spark.hadoop.fs.s3a.aws.credentials.provider',
                'software.amazon.awssdk.auth.credentials.EnvironmentVariableCredentialsProvider'
            ).config('spark.sql.sources.parallelPartitionDiscovery.parallelism', '2')
    )

    packages = ['org.apache.hadoop:hadoop-aws:3.4.2',]
    session = configure_spark_with_delta_pip(
        builder, extra_packages=packages
    ).getOrCreate()

    yield session

    session.stop()


@pytest.fixture
def silver_path(spark: SparkSession, tmp_path: Path) -> str:
    silver_df = spark.createDataFrame(
        [
            ('enwiki', 1, datetime(2026, 11, 23, 16, 5, tzinfo=timezone.utc), 'Python', 'edit', False), 
            ('enwiki', 2, datetime(2026, 11, 23, 17, 5, tzinfo=timezone.utc), 'Python', 'edit', True),
            ('ruwiki', 3, datetime(2026, 11, 23, 18, 5, tzinfo=timezone.utc), 'Scala',  'edit', False),
            ('ruwiki', 4, datetime(2026, 11, 23, 19, 5, tzinfo=timezone.utc), 'Scala',  'edit', True), 
        ], ['wiki', 'id', 'event_timestamp', 'title', 'type', 'bot']
    )

    df_path = str(tmp_path / 'silver')
    silver_df.write.format('delta').save(df_path)
    return df_path


@pytest.fixture
def storage():
    client = create_s3_client()
    yield S3Storage(client, 'wikimedia-tests')
    client.close()


@pytest.fixture
def test_key(storage: S3Storage):
    key = f'tests/{uuid4().hex}.json'
    yield key
    storage.delete_object(key)


@pytest.fixture
def test_prefix(storage: S3Storage):
    prefix = f'tests/{uuid4().hex}/'
    yield prefix

    for key, _ in storage.list_objects(prefix):
        storage.delete_object(key)
