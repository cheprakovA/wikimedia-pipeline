import logging

from src.config import (
    BRONZE_SILVER_CHECKPOINT_S3_PATH,
    BRONZE_STREAMING_DATA_S3_PATH,
    GOLD_STREAMING_DATA_S3_PATH,
    HOURLY_BOT_ACTIVITY_CHECKPOINT_S3_PATH,
    HOURLY_CHANGES_CHECKPOINT_S3_PATH,
    PAGE_EDIT_COUNTS_CHECKPOINT_S3_PATH,
    SILVER_STREAMING_DATA_S3_PATH,
)
from src.logging_config import configure_logging
from src.retention import is_checkpoint_fully_consumed, vacuum_delta_table
from src.spark_session import create_spark_session

logger = logging.getLogger(__name__)


def run():
    """
    Run the vacuum process on the Delta tables.
    """

    logger.info('vacuum processing')

    spark = create_spark_session(app_name='WikimediaMaintenance')

    logger.info('spark configured')

    try:
        dependencies = [
            (BRONZE_STREAMING_DATA_S3_PATH, BRONZE_SILVER_CHECKPOINT_S3_PATH, True),
            (SILVER_STREAMING_DATA_S3_PATH, HOURLY_CHANGES_CHECKPOINT_S3_PATH, True),
            (SILVER_STREAMING_DATA_S3_PATH, HOURLY_BOT_ACTIVITY_CHECKPOINT_S3_PATH, True),
            (SILVER_STREAMING_DATA_S3_PATH, PAGE_EDIT_COUNTS_CHECKPOINT_S3_PATH, True),
        ]

        for source, checkpoint, scc_flag in dependencies:
            fully_consumed = is_checkpoint_fully_consumed(
                spark=spark,
                source_path=source,
                checkpoint_path=checkpoint,
                skip_change_commits=scc_flag,
            )

            if fully_consumed is False:
                logger.warning(
                    f'checkpoint {checkpoint} is not fully consumed; skipping vacuum process'
                )
                return

        logger.info('starting vacuum process')

        cleanup_tables = [
            BRONZE_STREAMING_DATA_S3_PATH,
            SILVER_STREAMING_DATA_S3_PATH,
            GOLD_STREAMING_DATA_S3_PATH + '/hourly_changes',
            GOLD_STREAMING_DATA_S3_PATH + '/hourly_bot_activity',
            GOLD_STREAMING_DATA_S3_PATH + '/page_edit_counts',
            GOLD_STREAMING_DATA_S3_PATH + '/top_edited_pages',
            GOLD_STREAMING_DATA_S3_PATH + '/detect_activity_spikes',
        ]

        for table_path in cleanup_tables:
            logger.info(f'vacuuming table: {table_path}')
            vacuum_delta_table(spark, table_path)
            logger.info(f'finished vacuuming table: {table_path}')
    finally:
        spark.stop()


if __name__ == '__main__':
    configure_logging()
    run()
