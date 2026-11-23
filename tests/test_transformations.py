import pytest
from pyspark.sql import SparkSession

from src.transformations import transform_bronze_to_silver


@pytest.fixture(scope='module')
def spark():
    session = (
        SparkSession.builder
            .master('local[2]')
            .appName('SparkTests')
            .config('spark.driver.memory', '1g')
            .config('spark.sql.session.timeZone', 'UTC')
            .getOrCreate()
    )

    yield session

    session.stop()


def test_transform_bronze_to_silver(spark):
    bronze_df = spark.read.json('tests/fixtures/events.jsonl')
    silver_df = transform_bronze_to_silver(bronze_df)

    assert silver_df.count() == 2
    assert silver_df.count() == silver_df.distinct().count()