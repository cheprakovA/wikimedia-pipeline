import logging
import time
from datetime import UTC, datetime

from src.config import (
    ACTIVITY_SPIKES_CDF_CHECKPOINT_KEY,
    GOLD_CDF_DATA_S3_PATH,
    LATE_EVENTS_DATA_S3_PATH,
    S3_BUCKET,
    SILVER_GOLD_CDF_CHECKPOINT_KEY,
    SILVER_STREAMING_DATA_S3_PATH,
    SPIKE_HISTORY_SIZE,
    TOP_EDITED_PAGES_CDF_CHECKPOINT_KEY,
    TOP_RANK_N,
)
from src.logging_config import configure_logging
from src.s3_storage import S3Storage, create_s3_client
from src.spark_session import create_spark_session
from src.streaming_silver_to_gold import CdfMartConfig, run_batch_mart, run_cdf_marts
from src.transformations import (
    aggregate_hourly_bot_activity,
    aggregate_hourly_changes,
    aggregate_page_edit_counts,
    detect_activity_spikes,
    hourly_bot_activity_cdf,
    hourly_changes_cdf,
    page_edit_counts_cdf,
    rank_top_edited_pages,
)

logger = logging.getLogger(__name__)


def run():
    logger.info('silver -> gold processing')

    start = time.perf_counter()
    spark = create_spark_session('WikimediaSilverGold')
    logger.info(f'spark configured in {time.perf_counter() - start:.2f} seconds')

    now = datetime.now(UTC)

    try:
        client = create_s3_client()
        storage = S3Storage(client, S3_BUCKET)

        start_data_marts = time.perf_counter()

        merge_condition = 'old_data.wiki = new_data.wiki AND old_data.hour = new_data.hour'

        cdf_marts = {
            'hourly_changes': CdfMartConfig(
                output_path=GOLD_CDF_DATA_S3_PATH + '/hourly_changes',
                merge_condition=merge_condition,
                aggregation_function=hourly_changes_cdf,
                backfill_function=aggregate_hourly_changes,
            ),
            'hourly_bot_activity': CdfMartConfig(
                output_path=GOLD_CDF_DATA_S3_PATH + '/hourly_bot_activity',
                merge_condition=merge_condition,
                aggregation_function=hourly_bot_activity_cdf,
                backfill_function=aggregate_hourly_bot_activity,
            ),
            'page_edit_counts': CdfMartConfig(
                output_path=GOLD_CDF_DATA_S3_PATH + '/page_edit_counts',
                merge_condition=(f'{merge_condition} AND old_data.title = new_data.title'),
                aggregation_function=page_edit_counts_cdf,
                backfill_function=aggregate_page_edit_counts,
            ),
        }

        logger.info('starting <hourly_changes, hourly_bot_activity, page_edit_counts> calculation')

        start = time.perf_counter()
        run_cdf_marts(
            spark=spark,
            storage=storage,
            input_path=SILVER_STREAMING_DATA_S3_PATH,
            marts=cdf_marts,
            checkpoint_key=SILVER_GOLD_CDF_CHECKPOINT_KEY,
            now=now,
            late_events_output_path=LATE_EVENTS_DATA_S3_PATH,
        )

        logger.info(
            f'<hourly_changes, hourly_bot_activity, '
            'page_edit_counts> calculation completed in '
            f'{time.perf_counter() - start:.2f} seconds'
        )

        logger.info('processing <top_edited_pages>')

        start = time.perf_counter()
        run_batch_mart(
            spark=spark,
            storage=storage,
            input_path=GOLD_CDF_DATA_S3_PATH + '/page_edit_counts',
            output_path=GOLD_CDF_DATA_S3_PATH + '/top_edited_pages',
            checkpoint_key=TOP_EDITED_PAGES_CDF_CHECKPOINT_KEY,
            transformation_function=rank_top_edited_pages,
            top_n=TOP_RANK_N,
        )

        logger.info(
            f'<top_edited_pages> calculation completed in {time.perf_counter() - start:.2f} seconds'
        )

        logger.info('processing <activity_spikes>')

        start = time.perf_counter()
        run_batch_mart(
            spark=spark,
            storage=storage,
            input_path=GOLD_CDF_DATA_S3_PATH + '/hourly_changes',
            output_path=GOLD_CDF_DATA_S3_PATH + '/detect_activity_spikes',
            checkpoint_key=ACTIVITY_SPIKES_CDF_CHECKPOINT_KEY,
            transformation_function=detect_activity_spikes,
            history_size=SPIKE_HISTORY_SIZE,
        )

        logger.info(
            f'<activity_spikes> calculation completed in {time.perf_counter() - start:.2f} seconds'
        )

        logger.info(
            f'silver -> gold processing completed in '
            f'{time.perf_counter() - start_data_marts:.2f} seconds'
        )
    finally:
        spark.stop()


if __name__ == '__main__':
    configure_logging()
    run()
