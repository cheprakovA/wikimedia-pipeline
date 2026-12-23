import logging
import time

from src.spark_session import create_spark_session
from src.streaming_silver_to_gold import (
    CdfMartConfig,
    run_cdf_marts,
    run_batch_mart
)
from src.transformations import (
    aggregate_hourly_changes,
    aggregate_hourly_bot_activity,
    aggregate_page_edit_counts,
    hourly_changes_cdf,
    hourly_bot_activity_cdf,
    page_edit_counts_cdf,
    rank_top_edited_pages,
    detect_activity_spikes
)
from src.s3_storage import create_s3_client, S3Storage
from src.config import (
    S3_BUCKET,
    SILVER_GOLD_CDF_CHECKPOINT_KEY,
    TOP_EDITED_PAGES_CDF_CHECKPOINT_KEY,
    ACTIVITY_SPIKES_CDF_CHECKPOINT_KEY,
    SILVER_STREAMING_DATA_S3_PATH,
    GOLD_CDF_DATA_S3_PATH,
    TOP_RANK_N,
    SPIKE_HISTORY_SIZE
)


logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s %(levelname)s %(name)s %(message)s'
)


def run():
    logging.info('silver -> gold processing')
    start = time.perf_counter()

    spark = create_spark_session(
        'WikimediaSilverGold'
    )

    spark.conf.set('spark.sql.shuffle.partitions', 8)

    logging.info('spark configured in '
                 f'{time.perf_counter() - start:.2f} seconds')

    try:
        client = create_s3_client()
        storage = S3Storage(client, S3_BUCKET)

        start_data_marts = time.perf_counter()

        merge_condition = (
            'old_data.wiki = new_data.wiki AND '
            'old_data.hour = new_data.hour'
        )

        cdf_marts = {
            'hourly_changes': CdfMartConfig(
                output_path=GOLD_CDF_DATA_S3_PATH + '/hourly_changes',
                merge_condition=merge_condition,
                aggregation_function=hourly_changes_cdf,
                backfill_function=aggregate_hourly_changes
            ),
            'hourly_bot_activity': CdfMartConfig(
                output_path=GOLD_CDF_DATA_S3_PATH + '/hourly_bot_activity',
                merge_condition=merge_condition,
                aggregation_function=hourly_bot_activity_cdf,
                backfill_function=aggregate_hourly_bot_activity
            ),
            'page_edit_counts': CdfMartConfig(
                output_path=GOLD_CDF_DATA_S3_PATH + '/page_edit_counts',
                merge_condition=(
                    f'{merge_condition} AND old_data.title = new_data.title'
                ),
                aggregation_function=page_edit_counts_cdf,
                backfill_function=aggregate_page_edit_counts
            )         
        }

        logging.info(
            'starting <hourly_changes, hourly_bot_activity, '
            'page_edit_counts> calculation'
        )

        start = time.perf_counter()
        run_cdf_marts(
            spark=spark,
            storage=storage,
            input_path=SILVER_STREAMING_DATA_S3_PATH,
            marts=cdf_marts,
            checkpoint_key=SILVER_GOLD_CDF_CHECKPOINT_KEY
        )

        logging.info(f'<hourly_changes, hourly_bot_activity, ' 
                     'page_edit_counts> calculation completed in '
                     f'{time.perf_counter() - start:.2f} seconds')

        logging.info('processing <top_edited_pages>')  
                        
        start = time.perf_counter()
        run_batch_mart(
            spark=spark,
            storage=storage,
            input_path=GOLD_CDF_DATA_S3_PATH + '/page_edit_counts',
            output_path=GOLD_CDF_DATA_S3_PATH + '/top_edited_pages',
            checkpoint_key=TOP_EDITED_PAGES_CDF_CHECKPOINT_KEY,
            transformation_function=rank_top_edited_pages,
            top_n=TOP_RANK_N
        )

        logging.info(f'<top_edited_pages> calculation completed in '
                     f'{time.perf_counter() - start:.2f} seconds')

        logging.info('processing <activity_spikes>')    
                                
        start = time.perf_counter()
        run_batch_mart(
            spark=spark,
            storage=storage,
            input_path=GOLD_CDF_DATA_S3_PATH + '/hourly_changes',
            output_path=GOLD_CDF_DATA_S3_PATH + '/detect_activity_spikes',
            checkpoint_key=ACTIVITY_SPIKES_CDF_CHECKPOINT_KEY,
            transformation_function=detect_activity_spikes,
            history_size=SPIKE_HISTORY_SIZE
        )

        logging.info(f'<activity_spikes> calculation completed in '
                     f'{time.perf_counter() - start:.2f} seconds')

        logging.info(f'silver -> gold processing completed in '
                     f'{time.perf_counter() - start_data_marts:.2f} seconds')
    finally:
        spark.stop()


if __name__ == '__main__':
    run()