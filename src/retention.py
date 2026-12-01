from ast import literal_eval
from datetime import datetime, timedelta, timezone
import json
import logging

from delta import DeltaTable
from pyspark.sql import SparkSession, Window
from pyspark.sql.functions import col, date_trunc, desc, expr, lit, row_number
from pyspark.sql.streaming.query import StreamingQuery

from src.s3_storage import S3Storage
from src.manifest import load_manifest, get_delta_version


def cleanup_raw_files(
    storage: S3Storage, 
    prefix: str, 
    checkpoint_key: str,
    retention_days: int = 7
) -> int:
    deleted_count = 0
    cutoff = datetime.now(timezone.utc) - timedelta(days=retention_days)

    processed_files = load_manifest(storage, checkpoint_key)

    for key, last_modified in storage.list_objects(prefix):
        if not key.endswith('jsonl'):
            continue

        if key not in processed_files:
            continue

        if last_modified < cutoff:
            storage.delete_object(key)
            deleted_count += 1
            logging.info(f'deleted file from storage: {key}')

    return deleted_count


def cleanup_delta_table(
    spark: SparkSession,
    table_path: str,
    timestamp_column: str,
    watermark: datetime | None = None,
    retention_days: int = 7
) -> None:
    if retention_days <= 0:
        raise ValueError('retention_days must be positive')

    cutoff = datetime.now(timezone.utc) - timedelta(days=retention_days)

    delta_table = DeltaTable.forPath(spark, table_path)

    condition = col(timestamp_column) < lit(cutoff)

    if watermark is not None:
       condition = condition & (col('window.end') <= lit(watermark))

    delta_table.delete(condition)


def cleanup_hourly_changes(
    spark: SparkSession,
    table_path: str, 
    watermark: datetime,
    retention_days: int = 7,
    history_size: int = 3
) -> None:
    if retention_days <= 0:
        raise ValueError('retention_days must be positive')

    if history_size <= 0:
        raise ValueError('history_size must be positive')

    cutoff = datetime.now(timezone.utc) - timedelta(days=retention_days)
    window = Window.partitionBy('wiki').orderBy(desc('window.start'))

    del_set = spark.read \
        .format('delta') \
        .load(table_path) \
        .where(col('window.start') < cutoff) \
        .withColumn('rn', row_number().over(window)) \
        .where(col('rn') > history_size) \
        .where(col('window.end') <= watermark) \

    
    delta_table = DeltaTable.forPath(spark, table_path)

    delta_table.alias('old_data') \
        .merge(
            del_set.alias('new_data'),
            'old_data.wiki = new_data.wiki AND '
            'old_data.window.start = new_data.window.start'
        ) \
        .whenMatchedDelete() \
        .execute()

    logging.info(f'deleted < {cutoff} from table {table_path}')


def is_source_fully_consumed(
    spark: SparkSession,
    query: StreamingQuery,
    source_path: str,
    checkpoint_path: str
) -> bool:
    progress = query.lastProgress or {}
    sources = progress.get('sources', [])
    end_offset = sources[0].get('endOffset') if sources else None

    if isinstance(end_offset, str):
        end_offset = literal_eval(end_offset)

    if end_offset is None:
        return False

    batch_id = progress['batchId']

    hadoop_conf = spark.sparkContext._jsc.hadoopConfiguration()
    jvm = spark.sparkContext._jvm

    commit_path = jvm.org.apache.hadoop.fs.Path(
        f'{checkpoint_path}/commits/{batch_id}'
    )

    fs = commit_path.getFileSystem(hadoop_conf)
    is_committed = fs.exists(commit_path)

    source_id = DeltaTable.forPath(spark, source_path) \
        .detail().select('id').first()[0]
    
    source_version = get_delta_version(spark, source_path)

    is_consumed = (
        not end_offset['isStartingVersion']
            and end_offset['reservoirVersion'] > source_version
            and end_offset['reservoirId'] == source_id
            and is_committed
    )

    return is_consumed


def cleanup_silver_table(
    spark: SparkSession,
    table_path: str,
    timestamp_column: str,
    min_watermark: datetime,
    retention_days: int = 7
) -> None:
    if retention_days <= 0:
        raise ValueError('retention_days must be positive')

    cutoff = datetime.now(timezone.utc) - timedelta(days=retention_days)
    window_end = \
        date_trunc('hour', col(timestamp_column)) + \
        expr('INTERVAL 1 HOUR')

    condition = (
        (col(timestamp_column) < lit(cutoff)) 
        & (window_end <= lit(min_watermark))
    )
    
    delta_table = DeltaTable.forPath(spark, table_path)
    delta_table.delete(condition)


def vacuum_delta_table(
    spark: SparkSession,
    table_path: str
) -> None:
    if not DeltaTable.isDeltaTable(spark, table_path):
        raise ValueError(f'{table_path} is not a Delta table')
    
    delta_table = DeltaTable.forPath(spark, table_path)
    delta_table.vacuum()

    logging.info(f'vacuum completed for {table_path}')


def get_last_committed_batch_id(
    spark: SparkSession,
    checkpoint_path: str
) -> int | None:
    hadoop_conf = spark.sparkContext._jsc.hadoopConfiguration()
    jvm = spark.sparkContext._jvm

    commit_path = jvm.org.apache.hadoop.fs.Path(f'{checkpoint_path}/commits')

    fs = commit_path.getFileSystem(hadoop_conf)

    if not fs.exists(commit_path):
        return None

    status_list = fs.listStatus(commit_path)

    batch_ids = [
        int(status.getPath().getName())
        for status in status_list
        if status.isFile() and status.getPath().getName().isdigit()
    ]

    return max(batch_ids) if batch_ids else None


def read_committed_offset(
    spark: SparkSession,
    checkpoint_path: str
) -> str | None:
    hadoop_conf = spark.sparkContext._jsc.hadoopConfiguration()
    jvm = spark.sparkContext._jvm

    batch_id = get_last_committed_batch_id(spark, checkpoint_path)

    if batch_id is None:
        return None

    offset_path = jvm.org.apache.hadoop.fs.Path(
        f'{checkpoint_path}/offsets/{batch_id}'
    )

    fs = offset_path.getFileSystem(hadoop_conf)

    if not fs.exists(offset_path):
        return None

    stream = fs.open(offset_path)

    try:
        offset_str = jvm.org.apache.commons.io.IOUtils.toString(
            stream, 'UTF-8'
        ).strip()
    finally:
        stream.close()

    return offset_str if offset_str else None


def parse_delta_offset(offset_str: str) -> dict:
    offset_data = offset_str.splitlines()

    if len(offset_data) != 3 or offset_data[0] != 'v1':
        raise ValueError('invalid offset format')

    offset_data = offset_data[2].strip()
    return json.loads(offset_data)


def is_checkpoint_fully_consumed(
    spark: SparkSession,
    source_path: str,
    checkpoint_path: str
) -> bool:
    offset_str = read_committed_offset(spark, checkpoint_path)

    if offset_str is None:
        return False

    offset_data = parse_delta_offset(offset_str)

    source_id = DeltaTable.forPath(spark, source_path) \
            .detail().select('id').first()[0]
        
    source_version = get_delta_version(spark, source_path)

    is_consumed = (
        offset_data['isStartingVersion'] is False
            and offset_data['reservoirVersion'] > source_version
            and offset_data['reservoirId'] == source_id
    )

    return is_consumed