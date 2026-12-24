import json
import logging
import time
from ast import literal_eval
from datetime import UTC, datetime, timedelta

from delta import DeltaTable
from pyspark.sql import SparkSession, Window
from pyspark.sql.functions import col, date_trunc, desc, expr, lit, row_number
from pyspark.sql.streaming.query import StreamingQuery

from src.checkpoins import get_latest_committed_batch_id
from src.manifest import get_delta_version, load_manifest, load_source_version
from src.s3_storage import S3Storage

logger = logging.getLogger(__name__)


class SilverVersionMismatchError(RuntimeError):
    pass


def cleanup_raw_files(
    storage: S3Storage, prefix: str, checkpoint_key: str, retention_days: int = 7
) -> int:
    deleted_count = 0
    cutoff = datetime.now(UTC) - timedelta(days=retention_days)

    processed_files = load_manifest(storage, checkpoint_key)

    for key, last_modified in storage.list_objects(prefix):
        if not key.endswith('jsonl'):
            continue

        if key not in processed_files:
            continue

        if last_modified < cutoff:
            storage.delete_object(key)
            deleted_count += 1
            logger.info(f'deleted file from storage: {key}')

    return deleted_count


def cleanup_delta_table(
    spark: SparkSession,
    table_path: str,
    timestamp_column: str,
    watermark: datetime | None = None,
    retention_days: int = 7,
) -> None:
    if retention_days <= 0:
        raise ValueError('retention_days must be positive')

    cutoff = datetime.now(UTC) - timedelta(days=retention_days)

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
    history_size: int = 3,
) -> None:
    if retention_days <= 0:
        raise ValueError('retention_days must be positive')

    if history_size <= 0:
        raise ValueError('history_size must be positive')

    cutoff = datetime.now(UTC) - timedelta(days=retention_days)
    window = Window.partitionBy('wiki').orderBy(desc('window.start'))

    del_set = (
        spark.read.format('delta')
        .load(table_path)
        .where(col('window.start') < cutoff)
        .withColumn('rn', row_number().over(window))
        .where(col('rn') > history_size)
        .where(col('window.end') <= watermark)
    )
    delta_table = DeltaTable.forPath(spark, table_path)

    delta_table.alias('old_data').merge(
        del_set.alias('new_data'),
        'old_data.wiki = new_data.wiki AND old_data.window.start = new_data.window.start',
    ).whenMatchedDelete().execute()

    logger.info(f'deleted < {cutoff} from table {table_path}')


def is_source_fully_consumed(
    spark: SparkSession, query: StreamingQuery, source_path: str, checkpoint_path: str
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

    commit_path = jvm.org.apache.hadoop.fs.Path(f'{checkpoint_path}/commits/{batch_id}')

    fs = commit_path.getFileSystem(hadoop_conf)
    is_committed = fs.exists(commit_path)

    source_id = DeltaTable.forPath(spark, source_path).detail().select('id').first()[0]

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
    retention_days: int = 7,
) -> None:
    if retention_days <= 0:
        raise ValueError('retention_days must be positive')

    cutoff = datetime.now(UTC) - timedelta(days=retention_days)
    window_end = date_trunc('hour', col(timestamp_column)) + expr('INTERVAL 1 HOUR')

    condition = (col(timestamp_column) < lit(cutoff)) & (window_end <= lit(min_watermark))

    delta_table = DeltaTable.forPath(spark, table_path)
    delta_table.delete(condition)


def vacuum_delta_table(spark: SparkSession, table_path: str) -> None:
    if not DeltaTable.isDeltaTable(spark, table_path):
        raise ValueError(f'{table_path} is not a Delta table')

    delta_table = DeltaTable.forPath(spark, table_path)
    delta_table.vacuum()

    logger.info(f'vacuum completed for {table_path}')


def get_last_committed_batch_id(spark: SparkSession, checkpoint_path: str) -> int | None:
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


def read_committed_offset(spark: SparkSession, checkpoint_path: str) -> str | None:
    hadoop_conf = spark.sparkContext._jsc.hadoopConfiguration()
    jvm = spark.sparkContext._jvm

    batch_id = get_last_committed_batch_id(spark, checkpoint_path)

    if batch_id is None:
        return None

    offset_path = jvm.org.apache.hadoop.fs.Path(f'{checkpoint_path}/offsets/{batch_id}')

    fs = offset_path.getFileSystem(hadoop_conf)

    if not fs.exists(offset_path):
        return None

    stream = fs.open(offset_path)

    try:
        offset_str = jvm.org.apache.commons.io.IOUtils.toString(stream, 'UTF-8').strip()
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
    checkpoint_path: str,
    skip_change_commits: bool = False,
) -> bool:
    start = time.monotonic()
    offset_str = read_committed_offset(spark, checkpoint_path)

    if offset_str is None:
        return False

    offset_data = parse_delta_offset(offset_str)

    source_id = DeltaTable.forPath(spark, source_path).detail().select('id').first()[0]

    source_version = get_delta_version(spark, source_path)

    if offset_data['isStartingVersion'] or offset_data['reservoirId'] != source_id:
        return False

    if skip_change_commits:
        is_consumed = all(
            is_delete_only_commit(spark, source_path, version)
            for version in range(offset_data['reservoirVersion'], source_version + 1)
        )
    else:
        is_consumed = offset_data['reservoirVersion'] > source_version

    logger.info(
        'checkpoint: %s <reservoirVersion=%s, source_version=%s, '
        'isStartingVersion=%s, id_matches=%s, consumed=%s>',
        checkpoint_path,
        offset_data['reservoirVersion'],
        source_version,
        offset_data['isStartingVersion'],
        offset_data['reservoirId'] == source_id,
        is_consumed,
    )
    logger.info(f'checkpoint {checkpoint_path} validated in {time.monotonic() - start:.2f} seconds')

    return is_consumed


def is_delete_only_commit(spark: SparkSession, source_path: str, version: int) -> bool:
    has_remove = False

    hadoop_conf = spark.sparkContext._jsc.hadoopConfiguration()
    jvm = spark.sparkContext._jvm

    delta_log = jvm.org.apache.hadoop.fs.Path(f'{source_path}/_delta_log/{version:020d}.json')

    fs = delta_log.getFileSystem(hadoop_conf)

    if not fs.exists(delta_log):
        return False

    stream = fs.open(delta_log)

    try:
        commit_str = jvm.org.apache.commons.io.IOUtils.toString(stream, 'UTF-8').strip()

        for line in commit_str.splitlines():
            action = json.loads(line)

            if set(action) == {'commitInfo'}:
                continue

            if set(action) == {'remove'} and action['remove'].get('dataChange') is True:
                has_remove = True
            else:
                return False
    finally:
        stream.close()

    return has_remove


def read_committed_watermark(storage: S3Storage, checkpoint_key: str) -> datetime | None:
    max_batch_id = get_latest_committed_batch_id(storage, checkpoint_key)

    if max_batch_id is None:
        return None

    commit_path = f'{checkpoint_key.rstrip("/")}/commits/{max_batch_id}'
    latest_commit_raw = storage.read_text(commit_path)

    if latest_commit_raw is not None:
        latest_commit = json.loads(latest_commit_raw.split('\n')[1])
        ms = latest_commit.get('nextBatchWatermarkMs')

        if ms is not None and ms > 0:
            watermark = datetime.fromtimestamp(ms / 1000, tz=UTC)

            logger.info(
                'checkpoint %s <batch_id=%s, watermark=%s>',
                checkpoint_key,
                max_batch_id,
                watermark.isoformat(),
            )

            return watermark

    return None


def apply_silver_retention(
    spark: SparkSession,
    storage: S3Storage,
    silver_path: str,
    checkpoint_key: str,
    gold_paths: list[str],
) -> None:
    last_processed_version, params = load_source_version(storage, checkpoint_key) or (
        None,
        {},
    )

    if last_processed_version is None or not params.get('finalized_before'):
        raise ValueError('missing source version or finalization boundary')

    finalized_before = datetime.fromisoformat(params['finalized_before'])

    if finalized_before.utcoffset() != timedelta(0):
        raise ValueError('<finalized_before> not timezone-aware with zero utc offset')

    if finalized_before.minute or finalized_before.second or finalized_before.microsecond:
        raise ValueError('<finalized_before> not aligned to an hour')

    silver_version = get_delta_version(spark, silver_path)

    if silver_version > last_processed_version:
        raise SilverVersionMismatchError(
            f'silver version {silver_version} is ahead of checkpoint {last_processed_version}'
        )

    if silver_version < last_processed_version:
        raise RuntimeError(
            f'silver version {silver_version} is behind checkpoint {last_processed_version}'
        )

    if not gold_paths:
        raise ValueError('gold paths must not be empty')

    for gold_path in gold_paths:
        if not DeltaTable.isDeltaTable(spark, gold_path):
            raise RuntimeError(f'gold table is missing or invalid: {gold_path}')

    silver = DeltaTable.forPath(spark, silver_path)
    silver.delete(col('event_timestamp') < lit(finalized_before))


def is_cdf_checkpoint_fully_consumed(
    spark: SparkSession,
    storage: S3Storage,
    silver_path: str,
    checkpoint_key: str,
) -> bool:
    last_processed_version, _ = load_source_version(storage, checkpoint_key) or (None, {})
    silver_version = get_delta_version(spark, silver_path)
    return last_processed_version == silver_version
