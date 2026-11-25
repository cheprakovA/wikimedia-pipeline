from datetime import datetime, timezone
from pathlib import Path
import shutil

from delta.tables import DeltaTable
from pyspark.sql import SparkSession
from pyspark.sql.functions import sum

from unittest.mock import patch

from src.bronze_to_silver import run_pipeline as bts_pipeline
from src.silver_to_gold import run_pipeline as stg_pipeline
from src.manifest import load_silver_version


def test_delta_write_read(spark: SparkSession, tmp_path: Path):
    path = str(tmp_path / 'delta_table')

    df = spark.createDataFrame(
        [('enwiki', 1), ('ruwiki', 2)],
        ['wiki', 'id']
    )

    df.write.format('delta').mode('overwrite').save(path)

    restored_df = spark.read.format('delta').load(path)

    assert restored_df.count() == 2
    assert (tmp_path / 'delta_table' / '_delta_log').exists()


def test_read_versions(spark: SparkSession, tmp_path: Path):
    path = str(tmp_path / 'delta_table')

    df = spark.createDataFrame(
        [('enwiki', 1), ('ruwiki', 2)],
        ['wiki', 'id']
    )
    
    df.write.format('delta').mode('overwrite').save(path)

    df = df.union(
        spark.createDataFrame(
            [('frwiki', 3), ('dewiki', 4)], 
            ['wiki', 'id']
        )
    )

    df.write.format('delta').mode('overwrite').save(path)

    history = spark.sql(f'DESCRIBE HISTORY delta.`{path}`')
    history.select('version', 'operation').show()

    v0 = spark.read.format('delta').option('versionAsOf', 0).load(path)
    v1 = spark.read.format('delta').option('versionAsOf', 1).load(path)

    assert v0.count() == 2
    assert v1.count() == 4


def test_no_new_files(spark: SparkSession, tmp_path: Path):
    input_path = tmp_path / 'event_test.jsonl'
    output_path = str(tmp_path / 'silver')
    manifest_path = tmp_path / 'manifest.json'

    input_path.write_text(
        '{"wiki":"enwiki","id":1,"timestamp":1764000000,'
        '"title":"Python","type":"edit","bot":false}\n'
    )

    bts_pipeline(spark, input_path, output_path, manifest_path)

    with patch('src.bronze_to_silver.DeltaTable.forPath') as mock_delta:
        bts_pipeline(spark, input_path, output_path, manifest_path)

        mock_delta.assert_not_called()


def test_gold_skipped_when_version_unchanged(spark: SparkSession, tmp_path: Path, silver_path: str):
    output_dir = str(tmp_path / 'gold')
    checkpoint_path = tmp_path / 'checkpoint.json'

    stg_pipeline(spark, silver_path, output_dir, checkpoint_path)

    assert load_silver_version(checkpoint_path) == 0

    with patch('src.silver_to_gold.aggregate_hourly_changes') as mock_aggregate:
        stg_pipeline(spark, silver_path, output_dir, checkpoint_path)

        mock_aggregate.assert_not_called()


def test_gold_recalculated_when_version_changed(spark: SparkSession, tmp_path: Path, silver_path: str):
    output_dir = str(tmp_path / 'gold')
    checkpoint_path = tmp_path / 'checkpoint.json'

    stg_pipeline(spark, silver_path, output_dir, checkpoint_path)

    tmp_df = spark.createDataFrame([
            ('enwiki', 5, datetime(2026, 11, 23, 22, 5, tzinfo=timezone.utc), 'Java', 'edit', True)
        ], ['wiki', 'id', 'event_timestamp', 'title', 'type', 'bot'])

    tmp_df.write.format('delta').mode('append').save(str(silver_path))

    stg_pipeline(spark, silver_path, output_dir, checkpoint_path)

    assert load_silver_version(checkpoint_path) == 1

    hourly_df = spark.read.format('delta').load(
        output_dir.rstrip('/') + '/hourly_changes'
    )
    total = hourly_df.agg(sum('event_count')).first()[0]

    assert total == 5


def test_gold_recalculated_when_mart_missing(spark: SparkSession, tmp_path: Path, silver_path: str):
    output_dir = str(tmp_path / 'gold')
    checkpoint_path = tmp_path / 'checkpoint.json'

    stg_pipeline(spark, silver_path, output_dir, checkpoint_path)

    shutil.rmtree(output_dir.rstrip('/') + '/hourly_changes')

    stg_pipeline(spark, silver_path, output_dir, checkpoint_path)

    assert DeltaTable.isDeltaTable(spark, output_dir.rstrip('/') + '/hourly_changes')
    assert load_silver_version(checkpoint_path) == 0

