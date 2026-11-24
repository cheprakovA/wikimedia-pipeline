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
    )

    session = configure_spark_with_delta_pip(builder).getOrCreate()

    yield session

    session.stop()