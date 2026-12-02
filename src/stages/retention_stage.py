import json
import sys
import logging
import time
from datetime import datetime


from src.spark_session import create_spark_session
from src.retention import (
    cleanup_delta_table,
    cleanup_hourly_changes,
    cleanup_silver_table,
    is_checkpoint_fully_consumed
)
from src.config import (
    RETENTION_DAYS,
    SPIKE_HISTORY_SIZE,
    BRONZE_STREAMING_DATA_S3_PATH,
    SILVER_STREAMING_DATA_S3_PATH,
    GOLD_STREAMING_DATA_S3_PATH,
    BRONZE_SILVER_CHECKPOINT_S3_PATH,
    HOURLY_CHANGES_CHECKPOINT_S3_PATH,
    HOURLY_BOT_ACTIVITY_CHECKPOINT_S3_PATH,
    PAGE_EDIT_COUNTS_CHECKPOINT_S3_PATH
)


logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s %(levelname)s %(name)s %(message)s'
)


def parse_watermark(value: str | None) -> datetime | None:
    return datetime.fromisoformat(value) if value is not None else None


def parse_bool(value: bool) -> bool:
    if not isinstance(value, bool):
        raise ValueError('Expected boolean value')
    return value


def run(silver_state: dict, gold_state: dict):
    logging.info('cleanup processing')

    spark = create_spark_session(
        'WikimediaCleanup'
    )

    logging.info('spark configured')

    try:
        bronze_is_consumed = parse_bool(silver_state['bronze_is_consumed'])

        hourly_changes_fully_consumed = \
            parse_bool(gold_state['hourly_changes_fully_consumed'])
        hourly_bot_activity_fully_consumed = \
            parse_bool(gold_state['hourly_bot_activity_fully_consumed'])
        page_edit_counts_fully_consumed = \
            parse_bool(gold_state['page_edit_counts_fully_consumed'])

        hourly_changes_watermark = parse_watermark(
            gold_state['hourly_changes_watermark']
        )
        hourly_bot_activity_watermark = parse_watermark(
            gold_state['hourly_bot_activity_watermark']
        )
        page_edit_counts_watermark = parse_watermark(
            gold_state['page_edit_counts_watermark']
        )

        bronze_checkpoint_consumed = is_checkpoint_fully_consumed(
            spark=spark,
            source_path=BRONZE_STREAMING_DATA_S3_PATH,
            checkpoint_path=BRONZE_SILVER_CHECKPOINT_S3_PATH
        )

        if bronze_is_consumed and bronze_checkpoint_consumed:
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

        hourly_changes_checkpoint_consumed = is_checkpoint_fully_consumed(
            spark,
            SILVER_STREAMING_DATA_S3_PATH,
            HOURLY_CHANGES_CHECKPOINT_S3_PATH
        )
        hourly_bot_activity_checkpoint_consumed = is_checkpoint_fully_consumed(
            spark,
            SILVER_STREAMING_DATA_S3_PATH,
            HOURLY_BOT_ACTIVITY_CHECKPOINT_S3_PATH
        )
        page_edit_counts_checkpoint_consumed = is_checkpoint_fully_consumed(
            spark,
            SILVER_STREAMING_DATA_S3_PATH,
            PAGE_EDIT_COUNTS_CHECKPOINT_S3_PATH
        )

        if (
            hourly_changes_checkpoint_consumed and
            hourly_bot_activity_checkpoint_consumed and
            page_edit_counts_checkpoint_consumed and
            hourly_changes_fully_consumed and
            hourly_bot_activity_fully_consumed and
            page_edit_counts_fully_consumed and
            hourly_changes_watermark is not None and
            hourly_bot_activity_watermark is not None and
            page_edit_counts_watermark is not None
        ):
            logging.info('starting silver cleanup')

            min_watermark = min(
                hourly_changes_watermark, 
                hourly_bot_activity_watermark, 
                page_edit_counts_watermark
            )
            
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
    finally:
        spark.stop()


if __name__ == '__main__':
    silver_state = json.loads(sys.argv[1])
    gold_state = json.loads(sys.argv[2])

    run(silver_state, gold_state)