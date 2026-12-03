import pickle
import logging
import time

from src.spark_session import create_spark_session
from src.streaming_silver_to_gold import (
    run_pipeline,
    aggregate_hourly_changes,
    aggregate_hourly_bot_activity,
    aggregate_page_edit_counts,
    run_batch_mart,
    rank_top_edited_pages,
    detect_activity_spikes
)
from src.s3_storage import create_s3_client, S3Storage
from src.config import (
    S3_BUCKET,
    HOURLY_CHANGES_CHECKPOINT_S3_PATH,
    HOURLY_BOT_ACTIVITY_CHECKPOINT_S3_PATH,
    PAGE_EDIT_COUNTS_CHECKPOINT_S3_PATH,
    TOP_EDITED_PAGES_CHECKPOINT_KEY,
    ACTIVITY_SPIKES_CHECKPOINT_KEY,
    SILVER_STREAMING_DATA_S3_PATH,
    GOLD_STREAMING_DATA_S3_PATH,
    TOP_RANK_N,
    SPIKE_HISTORY_SIZE
)


logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s %(levelname)s %(name)s %(message)s'
)


def run():
    logging.info('silver -> gold processing')

    spark = create_spark_session(
        'WikimediaSilverGold'
    )

    logging.info('spark configured')

    try:
        client = create_s3_client()
        storage = S3Storage(client, S3_BUCKET)

        start_data_marts = time.perf_counter()

        merge_condition = (
            'old_data.wiki = new_data.wiki AND ' \
            'old_data.window.start = new_data.window.start'
        )

        logging.info('starting hourly changes calculation')

        start = time.perf_counter()
        hourly_changes_watermark, hourly_changes_fully_consumed = run_pipeline(
            spark=spark, 
            checkpoint_path=HOURLY_CHANGES_CHECKPOINT_S3_PATH,
            silver_path=SILVER_STREAMING_DATA_S3_PATH,
            gold_path=GOLD_STREAMING_DATA_S3_PATH + '/hourly_changes',
            aggregation_function=aggregate_hourly_changes,
            merge_condition=merge_condition
        )

        logging.info(f'hourly changes calculation completed in '
                    f'{time.perf_counter() - start:.2f} seconds')

        logging.info('starting hourly bot activity calculation')
        
        start = time.perf_counter()
        hourly_bot_activity_watermark, hourly_bot_activity_fully_consumed = run_pipeline(
            spark=spark, 
            checkpoint_path=HOURLY_BOT_ACTIVITY_CHECKPOINT_S3_PATH,
            silver_path=SILVER_STREAMING_DATA_S3_PATH,
            gold_path=GOLD_STREAMING_DATA_S3_PATH + '/hourly_bot_activity',
            aggregation_function=aggregate_hourly_bot_activity,
            merge_condition=merge_condition
        )

        logging.info(f'hourly bot activity calculation completed in '
                    f'{time.perf_counter() - start:.2f} seconds')

        logging.info('starting page edit count calculation')
                
        start = time.perf_counter()
        page_edit_counts_watermark, page_edit_counts_fully_consumed = run_pipeline(
            spark=spark, 
            checkpoint_path=PAGE_EDIT_COUNTS_CHECKPOINT_S3_PATH,
            silver_path=SILVER_STREAMING_DATA_S3_PATH,
            gold_path=GOLD_STREAMING_DATA_S3_PATH + '/page_edit_counts',
            aggregation_function=aggregate_page_edit_counts,
            merge_condition=merge_condition + ' AND old_data.title = new_data.title'
        )

        logging.info(f'page edit counts calculation completed in '
                    f'{time.perf_counter() - start:.2f} seconds')

        logging.info('starting top edited pages calculation')
                        
        start = time.perf_counter()
        run_batch_mart(
            spark=spark,
            storage=storage,
            input_path=GOLD_STREAMING_DATA_S3_PATH + '/page_edit_counts',
            output_path=GOLD_STREAMING_DATA_S3_PATH + '/top_edited_pages',
            checkpoint_key=TOP_EDITED_PAGES_CHECKPOINT_KEY,
            transformation_function=rank_top_edited_pages,
            top_n=TOP_RANK_N
        )

        logging.info(f'top edited pages calculation completed in '
                    f'{time.perf_counter() - start:.2f} seconds')

        logging.info('starting activity spikes calculation')    
                                
        start = time.perf_counter()
        run_batch_mart(
            spark=spark,
            storage=storage,
            input_path=GOLD_STREAMING_DATA_S3_PATH + '/hourly_changes',
            output_path=GOLD_STREAMING_DATA_S3_PATH + '/detect_activity_spikes',
            checkpoint_key=ACTIVITY_SPIKES_CHECKPOINT_KEY,
            transformation_function=detect_activity_spikes,
            history_size=SPIKE_HISTORY_SIZE
        )

        logging.info(f'activity spikes calculation completed in '
                    f'{time.perf_counter() - start:.2f} seconds')

        logging.info(f'silver -> gold processing completed in '
                    f'{time.perf_counter() - start_data_marts:.2f} seconds')
    finally:
        spark.stop()

    result = {
        'hourly_changes_watermark': (
            hourly_changes_watermark.isoformat()
            if hourly_changes_watermark is not None
            else None
        ),
        'hourly_bot_activity_watermark': (
            hourly_bot_activity_watermark.isoformat()
            if hourly_bot_activity_watermark is not None
            else None
        ),
        'page_edit_counts_watermark': (
            page_edit_counts_watermark.isoformat()
            if page_edit_counts_watermark is not None
            else None
        ),
        'hourly_changes_fully_consumed': hourly_changes_fully_consumed,
        'hourly_bot_activity_fully_consumed': hourly_bot_activity_fully_consumed,
        'page_edit_counts_fully_consumed': page_edit_counts_fully_consumed,
    }

    with open('/tmp/task_result.pkl', 'wb') as file:
        pickle.dump(result, file)


if __name__ == '__main__':
    run()