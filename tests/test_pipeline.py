from pathlib import Path
from uuid import uuid4

from pyspark.sql import SparkSession
from pyspark.sql.functions import sum, col, when

from src.manifest import get_delta_version, load_manifest
from src.s3_storage import S3Storage
from src.bronze_to_silver import BRONZE_SCHEMA, run_pipeline as b2s_pipeline
from src.silver_to_gold import run_pipeline as s2g_pipeline
from transformations import transform_bronze_to_silver


def test_end_to_end_pipeline(storage: S3Storage, spark: SparkSession, 
                             test_prefix: str, tmp_path: Path):
    raw_data_path = Path('data', 'raw' , 'events_extended.jsonl')
    storage.upload_local_file(raw_data_path, test_prefix + raw_data_path.name)

    prepared_data_path = str(tmp_path / 'recent_changes')
    output_path = str(tmp_path / 'gold')

    manifest_key = f'{test_prefix}{uuid4().hex}.json'
    checkpoint_key = f'{test_prefix}{uuid4().hex}.json'

    b2s_pipeline(storage, spark, test_prefix, prepared_data_path, manifest_key)
    s2g_pipeline(storage, spark, prepared_data_path, output_path, checkpoint_key)

    mart_hourly_changes = spark.read \
        .format('delta') \
        .load(output_path.rstrip('/') + '/hourly_changes')
    
    mart_hourly_bot_activity = spark.read \
        .format('delta') \
        .load(output_path.rstrip('/') + '/hourly_bot_activity')
    
    mart_top_edited_pages = spark.read \
        .format('delta') \
        .load(output_path.rstrip('/') + '/top_edited_pages')

    mart_activity_spikes = spark.read \
        .format('delta') \
        .load(output_path.rstrip('/') + '/activity_spikes')

    silver = spark.read \
        .format('delta') \
        .load(prepared_data_path)

    assert test_prefix + raw_data_path.name in load_manifest(storage, manifest_key)

    assert silver.count() == 636
    assert mart_hourly_changes.count() == 72

    total_events = mart_hourly_changes.agg(sum(col('event_count'))).first()[0]

    assert total_events == 636
    assert mart_hourly_bot_activity.count() == 72
    assert mart_top_edited_pages.count() == 12

    assert mart_top_edited_pages.filter(
        ~col('rank').between(1, 10)
    ).count() == 0

    assert mart_top_edited_pages.groupBy('wiki', 'rank').count().filter(
        col('count') > 1
    ).count() == 0

    total_spikes = mart_activity_spikes.agg(
        sum(when(col('is_spike') == True, 1).otherwise(0))).first()[0]

    assert total_spikes == 6


def test_incremental_load(spark: SparkSession, storage: S3Storage, 
                          test_prefix: str, test_key: str, tmp_path: Path):
    raw_data_path = Path('data', 'raw', 'events_extended.jsonl')
    storage.upload_local_file(raw_data_path, test_prefix + raw_data_path.name)

    silver_data_path = str(tmp_path / 'recent_changes')

    b2s_pipeline(storage, spark, test_prefix, silver_data_path, test_key)

    delta_table = spark.read.format('delta') \
        .option('versionAsOf', 0) \
        .load(silver_data_path)

    assert delta_table.count() == 636

    increment_data_path = Path('tests', 'fixtures', 'events_incremental.jsonl')
    storage.upload_local_file(
        increment_data_path, test_prefix + increment_data_path.name
    )

    b2s_pipeline(storage, spark, test_prefix, silver_data_path, test_key)

    history = spark.sql(f'DESCRIBE HISTORY delta.`{silver_data_path}`')

    result = spark.read \
        .format('delta') \
        .load(silver_data_path)

    assert result.select('wiki', 'id').distinct().count() == 646
    assert result.count() == 646

    assert delta_table.exceptAll(result).count() == 0
    assert history.orderBy(col('version').desc()).first()['operation'] == 'MERGE'


def test_write_read_parquet(spark: SparkSession, tmp_path: Path):
    bronze_df = spark.read.schema(BRONZE_SCHEMA) \
        .json('tests/fixtures/events.jsonl')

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
        b2s_pipeline(storage, spark, test_prefix, output_path, test_key)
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
