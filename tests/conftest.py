from datetime import datetime, timezone
import os
from pathlib import Path

from delta import configure_spark_with_delta_pip
from pyspark.sql import SparkSession
import pytest


@pytest.fixture(scope='package')
def spark():
    builder = (
        SparkSession.builder
            .master('local[2]')
            .appName('SparkTests')
            .config('spark.driver.memory', '1g')
            .config('spark.sql.session.timeZone', 'UTC')
            .config('spark.sql.extensions',
                    'io.delta.sql.DeltaSparkSessionExtension')
            .config('spark.sql.catalog.spark_catalog',
                    'org.apache.spark.sql.delta.catalog.DeltaCatalog')
            .config('spark.databricks.delta.snapshotPartitions', '2')
    )

    session = configure_spark_with_delta_pip(builder).getOrCreate()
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




