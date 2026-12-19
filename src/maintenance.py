import logging

from src.spark_session import create_spark_session
from src.retention import (
    vacuum_delta_table, 
    is_checkpoint_fully_consumed
)
from src.config import (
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
    format='%(asctime)s %(levelname)s %(name)s %(message)s',
)


def run():
    '''
    Run the vacuum process on the Delta tables.
    '''

    logging.info('vacuum processing')

    spark = create_spark_session(
        app_name='WikimediaMaintenance'
    )

    logging.info('spark configured')

    try:
        dependencies = [
            (BRONZE_STREAMING_DATA_S3_PATH, BRONZE_SILVER_CHECKPOINT_S3_PATH,       True),
            (SILVER_STREAMING_DATA_S3_PATH, HOURLY_CHANGES_CHECKPOINT_S3_PATH,      True),
            (SILVER_STREAMING_DATA_S3_PATH, HOURLY_BOT_ACTIVITY_CHECKPOINT_S3_PATH, True),
            (SILVER_STREAMING_DATA_S3_PATH, PAGE_EDIT_COUNTS_CHECKPOINT_S3_PATH,    True)
        ]

        for source, checkpoint, scc_flag in dependencies:
            fully_consumed = is_checkpoint_fully_consumed(
                spark=spark,
                source_path=source,
                checkpoint_path=checkpoint,
                skip_change_commits=scc_flag
            )

            if fully_consumed is False:
                logging.warning(f'checkpoint {checkpoint} is not fully consumed; '
                                'skipping vacuum process')
                return

        logging.info('starting vacuum process')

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
            logging.info(f'vacuuming table: {table_path}')
            vacuum_delta_table(spark, table_path)
            logging.info(f'finished vacuuming table: {table_path}')
    finally:
        spark.stop()


if __name__ == '__main__':
    run()
