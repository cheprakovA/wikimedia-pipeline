import logging
import time
from collections.abc import Callable
from dataclasses import dataclass
from datetime import datetime, timedelta

from delta import DeltaTable
from pyspark.sql import Column, DataFrame, SparkSession, Window
from pyspark.sql.functions import col, date_trunc, lit, row_number

from src.manifest import get_delta_version, load_source_version, save_source_version
from src.retention import is_source_fully_consumed
from src.s3_storage import S3Storage
from src.transformations import extract_late_events, split_cdf_by_finalization

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class CdfMartConfig:
    output_path: str
    merge_condition: str
    aggregation_function: Callable[[DataFrame, DataFrame], DataFrame]
    backfill_function: Callable[[DataFrame], DataFrame]


def merge_cdf_mart(
    spark: SparkSession,
    silver_cdf: DataFrame,
    silver_snapshot: DataFrame,
    output_path: str,
    aggregation_function: Callable[[DataFrame, DataFrame], DataFrame],
    merge_condition: str,
) -> None:
    aggregated = aggregation_function(silver_cdf, silver_snapshot)

    if DeltaTable.isDeltaTable(spark, output_path):
        delta_table = DeltaTable.forPath(spark, output_path)
        delta_table.alias('old_data').merge(
            aggregated.alias('new_data'), merge_condition
        ).whenMatchedUpdateAll().whenNotMatchedInsertAll().execute()
    else:
        raise ValueError(f'gold table does not exist: {output_path}')


def run_batch_mart(
    spark: SparkSession,
    storage: S3Storage,
    input_path: str,
    output_path: str,
    checkpoint_key: str,
    transformation_function: Callable[..., DataFrame],
    **kwargs,
) -> None:
    current_version = get_delta_version(spark, input_path)
    saved_version, params = load_source_version(storage, checkpoint_key) or (None, {})

    if (
        current_version == saved_version
        and kwargs == params
        and DeltaTable.isDeltaTable(spark, output_path)
    ):
        logger.info(f'source version and parameters unchanged; skipping {output_path} calculation')
        return

    source_df = spark.read.format('delta').option('versionAsOf', current_version).load(input_path)

    result_df: DataFrame = transformation_function(source_df, **kwargs)
    result_df.write.format('delta').option('overwriteSchema', 'true').mode('overwrite').save(
        output_path
    )

    save_source_version(storage, checkpoint_key, current_version, **kwargs)


def process_batch(
    batch_df: DataFrame,
    batch_id: int,
    spark: SparkSession,
    output_path: str,
    merge_condition: str,
) -> None:
    batch_df.persist()

    try:
        if batch_df.isEmpty():
            return

        is_delta = DeltaTable.isDeltaTable(spark, output_path)

        if is_delta:
            delta_table = DeltaTable.forPath(spark, output_path)
            delta_table.alias('old_data').merge(
                batch_df.alias('new_data'), merge_condition
            ).whenMatchedUpdateAll().whenNotMatchedInsertAll().execute()
        else:
            batch_df.write.format('delta').save(output_path)
    finally:
        batch_df.unpersist()


def run_pipeline(
    spark: SparkSession,
    checkpoint_path: str,
    silver_path: str,
    gold_path: str,
    aggregation_function: Callable[[DataFrame], DataFrame],
    merge_condition: str,
) -> tuple[datetime | None, bool]:
    """
    Run the streaming pipeline from silver to gold.
    """

    silver_df = (
        spark.readStream.format('delta')
        .option('skipChangeCommits', 'true')
        .load(silver_path)
        .withWatermark('event_timestamp', '10 minutes')
    )

    aggregated = aggregation_function(silver_df)

    query = (
        aggregated.writeStream.foreachBatch(
            lambda batch_df, batch_id: process_batch(
                batch_df, batch_id, spark, gold_path, merge_condition
            )
        )
        .outputMode('update')
        .trigger(availableNow=True)
        .option('checkpointLocation', checkpoint_path)
        .start()
    )

    query.awaitTermination()

    fully_consumed = is_source_fully_consumed(
        spark=spark,
        query=query,
        source_path=silver_path,
        checkpoint_path=checkpoint_path,
    )

    progress = query.lastProgress

    if progress is None:
        return None, fully_consumed

    watermark = progress.get('eventTime', {}).get('watermark')

    if watermark is None:
        return None, fully_consumed

    return datetime.fromisoformat(watermark), fully_consumed


def calculate_finalized_before(
    now: datetime,
    previous_finalized_before: datetime | None,
    retention_days: int = 7,
) -> datetime:
    if retention_days <= 0:
        raise ValueError('<retention_days> should be positive number')

    if now.utcoffset() != timedelta(0):
        raise ValueError('<now> must be timezone-aware with zero utc offset')

    border = now - timedelta(days=retention_days)
    border = border.replace(microsecond=0, second=0, minute=0)

    if previous_finalized_before is None:
        return border

    if previous_finalized_before.utcoffset() != timedelta(0):
        raise ValueError('<previous_finalized_before> must be timezone-aware with zero utc offset')

    if (
        previous_finalized_before.minute
        or previous_finalized_before.second
        or previous_finalized_before.microsecond
    ):
        raise ValueError('<previous_finalized_before> must be aligned to an hour')

    return max(border, previous_finalized_before)


def merge_late_events(
    spark: SparkSession,
    late_events: DataFrame,
    output_path: str,
) -> None:
    window = Window.partitionBy('wiki', 'id').orderBy('_commit_version')

    late_events = (
        late_events.withColumn('rn', row_number().over(window))
        .filter(col('rn') == 1)
        .drop(col('rn'))
    )

    if not DeltaTable.isDeltaTable(spark, output_path):
        late_events.write.format('delta').option('overwriteSchema', 'true').mode('overwrite').save(
            output_path
        )
        return

    delta_table = DeltaTable.forPath(spark, output_path)
    delta_table.alias('old_data').merge(
        late_events.alias('new_data'), 'old_data.wiki = new_data.wiki AND old_data.id = new_data.id'
    ).whenNotMatchedInsertAll().execute()


def get_affected_hour_ranges(silver_cdf: DataFrame) -> list[tuple[datetime, datetime]]:
    changed_hours = (
        silver_cdf.select(date_trunc('hour', col('event_timestamp')).alias('hour'))
        .distinct()
        .orderBy('hour')
        .collect()
    )

    changed_hours: list[datetime] = [row[0] for row in changed_hours]
    changed_hours_intervals: list[tuple[datetime, datetime]] = []

    if not changed_hours:
        return []

    start = previous = changed_hours[0]

    for current in changed_hours[1:]:
        if previous + timedelta(hours=1) != current:
            changed_hours_intervals.append((start, previous))
            start = current
        previous = current

    changed_hours_intervals.append((start, previous))

    return changed_hours_intervals


def build_snapshot_predicate(ranges: list[tuple[datetime, datetime]]) -> Column:
    predicate = lit(False)

    for start, end in ranges:
        condition = (col('event_timestamp') >= lit(start)) & (
            col('event_timestamp') < lit(end + timedelta(hours=1))
        )
        predicate = predicate | condition

    return predicate


def build_merge_predicate(ranges: list[tuple[datetime, datetime]]) -> str:
    conditions = []

    for start, end in ranges:
        start_ = start.strftime('%Y-%m-%d %H:%M:%S')
        end_ = end.strftime('%Y-%m-%d %H:%M:%S')
        conditions.append(f"old_data.hour BETWEEN TIMESTAMP '{start_}' AND TIMESTAMP '{end_}'")

    return f'({" OR ".join(conditions)})'


def run_cdf_marts(
    spark: SparkSession,
    storage: S3Storage,
    input_path: str,
    marts: dict[str, CdfMartConfig],
    checkpoint_key: str,
    now: datetime,
    late_events_output_path: str,
) -> None:
    target_version = get_delta_version(spark, input_path)
    last_processed_version, params = load_source_version(storage, checkpoint_key) or (
        None,
        {},
    )
    previous_finalized_before = params.get('finalized_before')

    if previous_finalized_before is not None:
        previous_finalized_before = datetime.fromisoformat(previous_finalized_before)
    finalized_before = calculate_finalized_before(now, previous_finalized_before)

    if last_processed_version is None:
        silver_snapshot = (
            spark.read.format('delta').option('versionAsOf', target_version).load(input_path)
        )

        for name, mart in marts.items():
            logger.info(f'backfilling mart: {name}')

            mart_df = mart.backfill_function(silver_snapshot)
            mart_df.write.format('delta').option('overwriteSchema', 'true').mode('overwrite').save(
                mart.output_path
            )

        save_source_version(
            storage, checkpoint_key, target_version, finalized_before=finalized_before.isoformat()
        )
        return

    for mart in marts.values():
        if not DeltaTable.isDeltaTable(spark, mart.output_path):
            raise RuntimeError(f'gold table is missing or invalid: {mart.output_path}')

    if last_processed_version == target_version:
        logger.info('source version unchanged; skipping')
        if finalized_before != previous_finalized_before:
            save_source_version(
                storage,
                checkpoint_key,
                target_version,
                finalized_before=finalized_before.isoformat(),
            )
        return

    if last_processed_version > target_version:
        message = (
            f'checkpoint version {last_processed_version} exceeds source version {target_version}'
        )
        logger.error(message)
        raise ValueError(message)

    silver_cdf = (
        spark.read.format('delta')
        .option('readChangeFeed', 'true')
        .option('startingVersion', last_processed_version + 1)
        .option('endingVersion', target_version)
        .load(input_path)
    )

    if previous_finalized_before is None:
        open_events = silver_cdf
    else:
        open_events, closed_events = split_cdf_by_finalization(
            silver_cdf, previous_finalized_before
        )
        late_events = extract_late_events(closed_events)
        merge_late_events(spark, late_events, late_events_output_path)

    hour_ranges = get_affected_hour_ranges(open_events)

    if not hour_ranges:
        logger.info(
            'no open cdf events in versions %d-%d; skipping marts',
            last_processed_version + 1,
            target_version,
        )
        save_source_version(
            storage, checkpoint_key, target_version, finalized_before=finalized_before.isoformat()
        )
        return

    logger.info('affected hour ranges: %s', hour_ranges)

    silver_snapshot = (
        spark.read.format('delta')
        .option('versionAsOf', target_version)
        .load(input_path)
        .filter(build_snapshot_predicate(hour_ranges))
    )

    merge_predicate = build_merge_predicate(hour_ranges)

    for name, mart in marts.items():
        logger.info('processing mart <%s>', name)

        start = time.perf_counter()
        merge_cdf_mart(
            spark,
            open_events,
            silver_snapshot,
            mart.output_path,
            mart.aggregation_function,
            f'{mart.merge_condition} AND {merge_predicate}',
        )
        logger.info(
            '<%s> calculation completed in %.2f seconds',
            name,
            time.perf_counter() - start,
        )

    save_source_version(
        storage, checkpoint_key, target_version, finalized_before=finalized_before.isoformat()
    )
