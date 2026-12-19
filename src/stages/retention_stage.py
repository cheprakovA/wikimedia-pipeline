import logging
import time

from src.s3_storage import S3Storage, create_s3_client
from src.spark_session import create_spark_session
from src.retention import (
    read_committed_watermark,
    cleanup_delta_table,
    cleanup_hourly_changes,
    cleanup_silver_table,
    is_checkpoint_fully_consumed
)
from src.config import (
    S3_BUCKET,
    RETENTION_DAYS,
    SPIKE_HISTORY_SIZE,
    BRONZE_STREAMING_DATA_S3_PATH,
    SILVER_STREAMING_DATA_S3_PATH,
    GOLD_STREAMING_DATA_S3_PATH,
    BRONZE_SILVER_CHECKPOINT_S3_PATH,
    HOURLY_CHANGES_CHECKPOINT_KEY, 
    HOURLY_BOT_ACTIVITY_CHECKPOINT_KEY, 
    PAGE_EDIT_COUNTS_CHECKPOINT_KEY,
    HOURLY_CHANGES_CHECKPOINT_S3_PATH,
    HOURLY_BOT_ACTIVITY_CHECKPOINT_S3_PATH,
    PAGE_EDIT_COUNTS_CHECKPOINT_S3_PATH,
)


logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s %(levelname)s %(name)s %(message)s'
)


def run():
    logging.info('cleanup processing')
    start = time.perf_counter()

    spark = create_spark_session(
        'WikimediaCleanup'
    )

    logging.info('spark configured in '
                 f'{time.perf_counter() - start:.2f} seconds')

    try:
        client = create_s3_client()
        storage = S3Storage(client, S3_BUCKET)

        bronze_fully_consumed = is_checkpoint_fully_consumed(
            spark,
            BRONZE_STREAMING_DATA_S3_PATH,
            BRONZE_SILVER_CHECKPOINT_S3_PATH,
        )
        hourly_changes_fully_consumed = is_checkpoint_fully_consumed(
            spark,
            SILVER_STREAMING_DATA_S3_PATH,
            HOURLY_CHANGES_CHECKPOINT_S3_PATH,
        )
        hourly_bot_activity_fully_consumed = is_checkpoint_fully_consumed(
            spark,
            SILVER_STREAMING_DATA_S3_PATH,
            HOURLY_BOT_ACTIVITY_CHECKPOINT_S3_PATH,
        )
        page_edit_counts_fully_consumed = is_checkpoint_fully_consumed(
            spark,
            SILVER_STREAMING_DATA_S3_PATH,
            PAGE_EDIT_COUNTS_CHECKPOINT_S3_PATH,
        )

        hourly_changes_watermark = read_committed_watermark(
            storage, HOURLY_CHANGES_CHECKPOINT_KEY
        )
        hourly_bot_activity_watermark = read_committed_watermark(
            storage, HOURLY_BOT_ACTIVITY_CHECKPOINT_KEY
        )
        page_edit_counts_watermark = read_committed_watermark(
            storage, PAGE_EDIT_COUNTS_CHECKPOINT_KEY
        )

        if bronze_fully_consumed:
            logging.info('starting bronze cleanup')
            start = time.perf_counter()

            cleanup_delta_table(
                spark=spark, 
                table_path=BRONZE_STREAMING_DATA_S3_PATH, 
                timestamp_column='kafka_timestamp',
                retention_days=RETENTION_DAYS
            )

            logging.info(f'bronze cleanup completed in '
                         f'{time.perf_counter() - start:.2f} seconds')
        else:
            logging.warning('skipping bronze cleanup')

        if (
            hourly_changes_fully_consumed and
            hourly_bot_activity_fully_consumed and
            page_edit_counts_fully_consumed and
            hourly_changes_watermark is not None and
            hourly_bot_activity_watermark is not None and
            page_edit_counts_watermark is not None
        ):
            min_watermark = min(
                hourly_changes_watermark, 
                hourly_bot_activity_watermark, 
                page_edit_counts_watermark
            )

            logging.info('starting silver cleanup; '
                         f'min_watermark={min_watermark}')
            
            start = time.perf_counter()

            cleanup_silver_table(
                spark=spark, 
                table_path=SILVER_STREAMING_DATA_S3_PATH, 
                timestamp_column='event_timestamp',
                min_watermark=min_watermark,
                retention_days=RETENTION_DAYS
            )

            logging.info(f'silver cleanup completed in '
                         f'{time.perf_counter() - start:.2f} seconds')
        else:
            logging.warning('skipping silver cleanup')

        if hourly_bot_activity_watermark is not None:
            logging.info('starting hourly bot activity cleanup')
            start = time.perf_counter()

            cleanup_delta_table(
                spark=spark, 
                table_path=GOLD_STREAMING_DATA_S3_PATH + '/hourly_bot_activity', 
                timestamp_column='window.start',
                watermark=hourly_bot_activity_watermark,
                retention_days=RETENTION_DAYS
            )

            logging.info(f'hourly bot activity cleanup completed in '
                         f'{time.perf_counter() - start:.2f} seconds')
        else:
            logging.warning('skipping hourly bot activity cleanup')


        if page_edit_counts_watermark is not None:
            logging.info('starting page edit counts cleanup')
            start = time.perf_counter()

            cleanup_delta_table(
                spark=spark, 
                table_path=GOLD_STREAMING_DATA_S3_PATH + '/page_edit_counts', 
                timestamp_column='window.start',
                watermark=page_edit_counts_watermark,
                retention_days=RETENTION_DAYS
            )

            logging.info(f'page edit counts cleanup completed in '
                         f'{time.perf_counter() - start:.2f} seconds')
        else:
            logging.warning('skipping page edit counts cleanup')


        logging.info('starting activity spikes cleanup')
        start = time.perf_counter()

        cleanup_delta_table(
            spark=spark, 
            table_path=GOLD_STREAMING_DATA_S3_PATH + '/detect_activity_spikes', 
            timestamp_column='window.start',
            retention_days=RETENTION_DAYS
        )

        logging.info(f'activity spikes cleanup completed in '
                     f'{time.perf_counter() - start:.2f} seconds')

        logging.info('starting top edited pages cleanup')
        start = time.perf_counter()

        cleanup_delta_table(
            spark=spark, 
            table_path=GOLD_STREAMING_DATA_S3_PATH + '/top_edited_pages', 
            timestamp_column='window.start',
            retention_days=RETENTION_DAYS
        )

        logging.info(f'top edited pages cleanup completed in '
                     f'{time.perf_counter() - start:.2f} seconds')

        if hourly_changes_watermark is not None:
            logging.info('starting hourly changes cleanup')
            start = time.perf_counter()

            cleanup_hourly_changes(
                spark=spark, 
                table_path=GOLD_STREAMING_DATA_S3_PATH + '/hourly_changes', 
                watermark=hourly_changes_watermark,
                retention_days=RETENTION_DAYS,
                history_size=SPIKE_HISTORY_SIZE
            )

            logging.info(f'hourly changes cleanup completed in '
                         f'{time.perf_counter() - start:.2f} seconds')
        else:
            logging.warning('skipping hourly changes cleanup')
    finally:
        spark.stop()


if __name__ == '__main__':
    run()