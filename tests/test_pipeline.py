from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql.functions import sum, col, when

from src.bronze_to_silver import run_pipeline as bts_pipeline
from src.silver_to_gold import run_pipeline as stg_pipeline


def test_end_to_end_pipeline(spark: SparkSession, tmp_path: Path):
    raw_data_path = Path('data/raw/events_extended.jsonl')
    prepared_data_path = str(tmp_path / 'recent_changes')
    output_path = str(tmp_path / 'gold')
    manifest_path = tmp_path / 'manifest.json'
    checkpoint_path = tmp_path / 'checkpoint.json'

    bts_pipeline(spark, raw_data_path, prepared_data_path, manifest_path)
    stg_pipeline(spark, prepared_data_path, output_path, checkpoint_path)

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


def test_incremental_load(spark: SparkSession, tmp_path: Path):
    raw_data_path = Path('data/raw/events_extended.jsonl')
    increment_data_path = Path('tests/fixtures/events_incremental.jsonl')
    silver_data_path = str(tmp_path / 'recent_changes')
    manifest_path = tmp_path / 'manifest.json'

    bts_pipeline(spark, raw_data_path, silver_data_path, manifest_path)

    delta_table = spark.read.format('delta').load(silver_data_path)

    assert delta_table.count() == 636

    bts_pipeline(spark, increment_data_path, silver_data_path, manifest_path)

    history = spark.sql(f'DESCRIBE HISTORY delta.`{silver_data_path}`')
    # latest_version = history.selectExpr('max(version)').collect()

    result = spark.read \
        .format('delta') \
        .load(silver_data_path)
        # .option('versionAsOf', latest_version[0][0])

    assert result.select('wiki', 'id').distinct().count() == 646
    assert delta_table.exceptAll(result).count() == 0

    assert history.orderBy(col('version').desc()).first()['operation'] == 'MERGE'