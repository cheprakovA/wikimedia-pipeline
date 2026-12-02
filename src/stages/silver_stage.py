import json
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

    spark = create_spark_session(
        app_name='WikimediaBronzeSilver',
    )

    logging.info('spark configured')

    try:
        start = time.perf_counter()
        bronze_is_consumed = run_pipeline(
            spark=spark,
            bronze_path=BRONZE_STREAMING_DATA_S3_PATH,
            silver_path=SILVER_STREAMING_DATA_S3_PATH,
            checkpoint_path=BRONZE_SILVER_CHECKPOINT_S3_PATH
        )

        logging.info(f'bronze -> silver processing completed in '
                    f'{time.perf_counter() - start:.2f} seconds')
    finally:
        spark.stop()

    logging.getLogger('py4j').setLevel(logging.WARNING)

    print(json.dumps({
        'bronze_is_consumed': bronze_is_consumed
    }), flush=True)


if __name__ == '__main__':
    run()