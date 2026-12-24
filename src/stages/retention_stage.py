import logging
import time

from src.config import (
    BRONZE_SILVER_CHECKPOINT_S3_PATH,
    BRONZE_STREAMING_DATA_S3_PATH,
    GOLD_CDF_DATA_S3_PATH,
    RETENTION_DAYS,
    S3_BUCKET,
    SILVER_GOLD_CDF_CHECKPOINT_KEY,
    SILVER_STREAMING_DATA_S3_PATH,
)
from src.logging_config import configure_logging
from src.retention import (
    SilverVersionMismatchError,
    apply_silver_retention,
    cleanup_delta_table,
    is_checkpoint_fully_consumed,
)
from src.s3_storage import S3Storage, create_s3_client
from src.spark_session import create_spark_session

logger = logging.getLogger(__name__)


def run():
    logger.info('cleanup processing')

    start = time.perf_counter()
    spark = create_spark_session('WikimediaCleanup')
    logger.info(f'spark configured in {time.perf_counter() - start:.2f} seconds')

    try:
        client = create_s3_client()
        storage = S3Storage(client, S3_BUCKET)

        bronze_fully_consumed = is_checkpoint_fully_consumed(
            spark,
            BRONZE_STREAMING_DATA_S3_PATH,
            BRONZE_SILVER_CHECKPOINT_S3_PATH,
        )

        if bronze_fully_consumed:
            logger.info('starting bronze cleanup')
            start = time.perf_counter()

            cleanup_delta_table(
                spark=spark,
                table_path=BRONZE_STREAMING_DATA_S3_PATH,
                timestamp_column='kafka_timestamp',
                retention_days=RETENTION_DAYS,
            )

            logger.info(f'bronze cleanup completed in {time.perf_counter() - start:.2f} seconds')
        else:
            logger.warning('skipping bronze cleanup')

        logger.info('starting silver cleanup')

        gold_paths = [
            f'{GOLD_CDF_DATA_S3_PATH}/hourly_changes',
            f'{GOLD_CDF_DATA_S3_PATH}/hourly_bot_activity',
            f'{GOLD_CDF_DATA_S3_PATH}/page_edit_counts',
        ]

        start = time.perf_counter()
        apply_silver_retention(
            spark=spark,
            storage=storage,
            silver_path=SILVER_STREAMING_DATA_S3_PATH,
            checkpoint_key=SILVER_GOLD_CDF_CHECKPOINT_KEY,
            gold_paths=gold_paths,
        )
        logger.info(f'silver cleanup completed in {time.perf_counter() - start:.2f} seconds')

    except SilverVersionMismatchError as exc:
        logger.warning(f'skipping silver cleanup: {exc}')
    finally:
        spark.stop()


if __name__ == '__main__':
    configure_logging()
    run()
