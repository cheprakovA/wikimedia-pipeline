import logging
import time

from src.spark_session import create_spark_session
from src.streaming_bronze_to_silver import run_pipeline
from src.config import (
    BRONZE_STREAMING_DATA_S3_PATH,
    SILVER_STREAMING_DATA_S3_PATH,
    BRONZE_SILVER_CHECKPOINT_S3_PATH
)


logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s %(levelname)s %(name)s %(message)s'
)


def run():
    logging.info('bronze -> silver processing')
    start = time.perf_counter()

    spark = create_spark_session(
        app_name='WikimediaBronzeSilver',
    )

    logging.info('spark configured in '
                 f'{time.perf_counter() - start:.2f} seconds')

    try:
        start = time.perf_counter()
        run_pipeline(
            spark=spark,
            bronze_path=BRONZE_STREAMING_DATA_S3_PATH,
            silver_path=SILVER_STREAMING_DATA_S3_PATH,
            checkpoint_path=BRONZE_SILVER_CHECKPOINT_S3_PATH
        )

        logging.info(f'bronze -> silver processing completed in '
                     f'{time.perf_counter() - start:.2f} seconds')
    finally:
        spark.stop()


if __name__ == '__main__':
    run()