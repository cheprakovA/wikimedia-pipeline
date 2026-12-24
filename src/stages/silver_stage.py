import logging
import time

from src.config import (
    BRONZE_SILVER_CHECKPOINT_S3_PATH,
    BRONZE_STREAMING_DATA_S3_PATH,
    SILVER_STREAMING_DATA_S3_PATH,
)
from src.logging_config import configure_logging
from src.spark_session import create_spark_session
from src.streaming_bronze_to_silver import run_pipeline

logger = logging.getLogger(__name__)


def run():
    logger.info('bronze -> silver processing')

    start = time.perf_counter()
    spark = create_spark_session('WikimediaBronzeSilver')
    logger.info(f'spark configured in {time.perf_counter() - start:.2f} seconds')

    try:
        start = time.perf_counter()
        run_pipeline(
            spark=spark,
            bronze_path=BRONZE_STREAMING_DATA_S3_PATH,
            silver_path=SILVER_STREAMING_DATA_S3_PATH,
            checkpoint_path=BRONZE_SILVER_CHECKPOINT_S3_PATH,
        )

        logger.info(
            f'bronze -> silver processing completed in {time.perf_counter() - start:.2f} seconds'
        )
    finally:
        spark.stop()


if __name__ == '__main__':
    configure_logging()
    run()
