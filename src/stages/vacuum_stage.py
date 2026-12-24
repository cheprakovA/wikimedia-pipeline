import logging
import time

from delta import DeltaTable

from src.config import (
    BRONZE_SILVER_CHECKPOINT_S3_PATH,
    BRONZE_STREAMING_DATA_S3_PATH,
    GOLD_CDF_DATA_S3_PATH,
    LATE_EVENTS_DATA_S3_PATH,
    S3_BUCKET,
    SILVER_GOLD_CDF_CHECKPOINT_KEY,
    SILVER_STREAMING_DATA_S3_PATH,
)
from src.logging_config import configure_logging
from src.retention import (
    is_cdf_checkpoint_fully_consumed,
    is_checkpoint_fully_consumed,
    vacuum_delta_table,
)
from src.s3_storage import S3Storage, create_s3_client
from src.spark_session import create_spark_session

logger = logging.getLogger(__name__)


def run():
    """
    Run the vacuum process on the Delta tables.
    """

    logger.info('vacuum processing')

    start = time.perf_counter()
    spark = create_spark_session(app_name='WikimediaMaintenance')
    logger.info(f'spark configured in {time.perf_counter() - start:.2f} seconds')

    try:
        client = create_s3_client()
        storage = S3Storage(client, S3_BUCKET)

        bronze_fully_consumed = is_checkpoint_fully_consumed(
            spark=spark,
            source_path=BRONZE_STREAMING_DATA_S3_PATH,
            checkpoint_path=BRONZE_SILVER_CHECKPOINT_S3_PATH,
            skip_change_commits=True,
        )

        silver_fully_consumed = is_cdf_checkpoint_fully_consumed(
            spark=spark,
            storage=storage,
            silver_path=SILVER_STREAMING_DATA_S3_PATH,
            checkpoint_key=SILVER_GOLD_CDF_CHECKPOINT_KEY,
        )

        if not bronze_fully_consumed or not silver_fully_consumed:
            logger.warning('checkpoints not fully consumed; skipping vacuum')
            return

        cleanup_tables = [
            BRONZE_STREAMING_DATA_S3_PATH,
            SILVER_STREAMING_DATA_S3_PATH,
            GOLD_CDF_DATA_S3_PATH + '/hourly_changes',
            GOLD_CDF_DATA_S3_PATH + '/hourly_bot_activity',
            GOLD_CDF_DATA_S3_PATH + '/page_edit_counts',
            GOLD_CDF_DATA_S3_PATH + '/top_edited_pages',
            GOLD_CDF_DATA_S3_PATH + '/detect_activity_spikes',
        ]

        for table_path in cleanup_tables:
            if not DeltaTable.isDeltaTable(spark, table_path):
                raise ValueError(f'invalid delta table: {table_path}')

        if DeltaTable.isDeltaTable(spark, LATE_EVENTS_DATA_S3_PATH):
            cleanup_tables.append(LATE_EVENTS_DATA_S3_PATH)

        for table_path in cleanup_tables:
            logger.info(f'vacuuming table: {table_path}')
            vacuum_delta_table(spark, table_path)
            logger.info(f'finished vacuuming table: {table_path}')

    finally:
        spark.stop()


if __name__ == '__main__':
    configure_logging()
    run()
