import logging
import time

from src.kafka_to_bronze import run_pipeline
from src.spark_session import create_spark_session
from src.config import (
    BRONZE_STREAMING_DATA_S3_PATH,
    KAFKA_BRONZE_CHECKPOINT_S3_PATH
)


logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s %(levelname)s %(name)s %(message)s'
)


def run():
    logging.info('kafka -> bronze processing')
    start = time.perf_counter()

    extra_packages = [
        'org.apache.spark:spark-sql-kafka-0-10_2.13:4.1.4'
    ]

    spark = create_spark_session(
        app_name='WikimediaKafkaBronze',
        extra_packages=extra_packages
    )

    logging.info('spark configured in '
                 f'{time.perf_counter() - start:.2f} seconds')

    try:
        start = time.perf_counter()
        run_pipeline(
            spark=spark,
            bronze_path=BRONZE_STREAMING_DATA_S3_PATH,
            checkpoint_path=KAFKA_BRONZE_CHECKPOINT_S3_PATH
        )

        logging.info(f'kafka -> bronze processing completed in '
                    f'{time.perf_counter() - start:.2f} seconds')
    finally:
        spark.stop()


if __name__ == '__main__':
    run()