import logging
import time
from pathlib import Path

from src.spark_session import create_spark_session
from src.collector import collect
from src.bronze_to_silver import run_pipeline as b2s_pipeline
from src.silver_to_gold import run_pipeline as s2g_pipeline
from src.retention import cleanup_raw_files
from src.s3_storage import S3Storage, create_s3_client

from src.config import (
    SPIKE_HISTORY_SIZE,
    TOP_RANK_N,
    RETENTION_DAYS,
    BENCHMARK_MODE,
    S3_BUCKET,
    RAW_DATA_PREFIX,
    SILVER_DATA_S3_PATH,
    GOLD_DATA_S3_PATH,
    GOLD_CHECKPOINT_KEY,
    COLLECTOR_CHECKPOINT_KEY,
    MANIFEST_KEY
)

RAW_DATA_DIR = Path(RAW_DATA_PREFIX)
RAW_DATA_DIR.mkdir(parents=True, exist_ok=True)

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s %(levelname)s %(name)s %(message)s'
)


def run(max_events: int = 1000) -> None:
    logging.info(f'benchmark mode: {BENCHMARK_MODE}; spark-session creation')
    start = time.perf_counter()

    spark = create_spark_session(
        app_name='WikimediaBatchPipeline'
    )

    logging.info('spark configured in '
                 f'{time.perf_counter() - start:.2f} seconds')

    try:
        client = create_s3_client()
        storage = S3Storage(client, S3_BUCKET)
        
        if not BENCHMARK_MODE:
            logging.info(f'collecting {max_events} events from wiki api')

            start = time.perf_counter()
            collect(
                storage=storage, 
                checkpoint_key=COLLECTOR_CHECKPOINT_KEY, 
                raw_data_dir=RAW_DATA_DIR, 
                prefix=RAW_DATA_PREFIX, 
                max_events=max_events
            )

            logging.info(f'collected {max_events} events in '
                         f'{time.perf_counter() - start:.2f} seconds')

        logging.info('starting raw events processing')
        start = time.perf_counter()

        b2s_pipeline(
            storage=storage, 
            spark=spark, 
            input_path=RAW_DATA_PREFIX, 
            output_path=SILVER_DATA_S3_PATH, 
            checkpoint_key=MANIFEST_KEY
        )

        logging.info('silver processing completed in '
                     f'{time.perf_counter() - start:.2f} seconds')

        logging.info('starting data marts calculation')
        start = time.perf_counter()

        s2g_pipeline(
            storage=storage,
            spark=spark, 
            input_path=SILVER_DATA_S3_PATH, 
            output_path=GOLD_DATA_S3_PATH, 
            checkpoint_key=GOLD_CHECKPOINT_KEY,
            history_size=SPIKE_HISTORY_SIZE,
            top_n=TOP_RANK_N
        )

        logging.info('marts calculation completed in '
                     f'{time.perf_counter() - start:.2f} seconds')

        if not BENCHMARK_MODE:
            logging.info('starting cleanup')

            start = time.perf_counter()
            deleted_files = cleanup_raw_files(
                storage, RAW_DATA_PREFIX, MANIFEST_KEY, RETENTION_DAYS
            )

            logging.info(f'deleted {deleted_files} old files in '
                         f'{time.perf_counter() - start:.2f} seconds')

    except Exception:
        logging.exception('pipeline failed')
        raise

    finally:
        spark.stop()
        logging.info('spark stopped')


if __name__ == '__main__':
    run()