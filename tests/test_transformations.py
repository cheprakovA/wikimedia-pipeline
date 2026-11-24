from pathlib import Path

from delta import configure_spark_with_delta_pip
import pytest
from pyspark.sql import SparkSession
from pyspark.sql.functions import col

from src.transformations import transform_bronze_to_silver
from src.bronze_to_silver import run_pipeline


@pytest.fixture(scope='package')
def spark():
    builder = (
        SparkSession.builder
            .master('local[2]')
            .appName('SparkTests')
            .config('spark.driver.memory', '1g')
            .config('spark.sql.session.timeZone', 'UTC')
            .config("spark.sql.extensions",
                    "io.delta.sql.DeltaSparkSessionExtension")
            .config("spark.sql.catalog.spark_catalog",
                    "org.apache.spark.sql.delta.catalog.DeltaCatalog")
    )

    session = configure_spark_with_delta_pip(builder).getOrCreate()

    yield session

    session.stop()


def test_transform_bronze_to_silver(spark: SparkSession):
    bronze_df = spark.read.json('tests/fixtures/events.jsonl')
    silver_df = transform_bronze_to_silver(bronze_df)

    assert silver_df.count() == 2
    assert silver_df.count() == silver_df.distinct().count()


def test_write_read_parquet(spark: SparkSession, tmp_path: Path):
    bronze_df = spark.read.json('tests/fixtures/events.jsonl')
    silver_df = transform_bronze_to_silver(bronze_df).cache()

    output_path = str(tmp_path / 'recent_changes')

    silver_df.write \
        .mode('overwrite') \
        .parquet(output_path)

    restored_df = spark.read.parquet(str(output_path))

    assert silver_df.count() == restored_df.count()
    assert silver_df.schema == restored_df.schema

    assert silver_df.exceptAll(restored_df).count() == 0
    assert restored_df.exceptAll(silver_df).count() == 0

    silver_df.unpersist()


def test_pipeline_idempotency(spark: SparkSession, tmp_path: Path):
    spark.sparkContext.setLogLevel('ERROR')

    input_path = Path('tests', 'fixtures', 'events.jsonl')
    output_path = tmp_path / 'recent_changes'

    for _ in range(2):
        run_pipeline(spark, input_path, output_path)

    restored_df = spark.read.format('delta').load(str(output_path))
    unique_count = restored_df.select(col('wiki'), col('id')).distinct().count()

    assert restored_df.count() == 2
    assert unique_count == 2

    history = spark.sql(f'DESCRIBE HISTORY delta.`{str(output_path)}`')

    assert history.count() == 2

    v0 = spark.read.format('delta') \
        .option('versionAsOf', 0).load(str(output_path))

    v1 = spark.read.format('delta') \
        .option('versionAsOf', 1).load(str(output_path))

    assert v0.exceptAll(v1).count() == 0
    assert v1.exceptAll(v0).count() == 0

    
