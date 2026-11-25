import logging
from pathlib import Path
import time

from delta import configure_spark_with_delta_pip
from pyspark.sql import SparkSession

from src.collector import collect_data
from src.bronze_to_silver import run_pipeline as bronze_to_silver
from src.silver_to_gold import run_pipeline as silver_to_gold
from src.retention import cleanup_raw_files

from src.config import (MAX_EVENTS, 
                        SPARK_MASTER, 
                        SPARK_DRIVER_MEMORY, 
                        SPARK_SHUFFLE_PARTITIONS,
                        RETENTION_DAYS,
                        DELTA_SNAPSHOT_PARTITIONS,
                        BENCHMARK_MODE)


RAW_DATA_DIR = Path('data/raw')
SILVER_DATA_DIR = Path('data/silver')
GOLD_DATA_DIR = Path('data/gold')
MANIFEST_PATH = Path('data/checkpoints/bronze_to_silver.json')
SILVER_VERSION_CHECKPOINT_PATH =  Path('data/checkpoints/silver_to_gold.json')
COLLECTOR_CHECKPOINT_PATH = Path('data/checkpoints/collector.json')

RAW_DATA_DIR.mkdir(parents=True, exist_ok=True)
SILVER_DATA_DIR.mkdir(parents=True, exist_ok=True)
GOLD_DATA_DIR.mkdir(parents=True, exist_ok=True)


logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s %(levelname)s %(name)s %(message)s'
)


def run():
    logging.info(f'benchmark mode: {BENCHMARK_MODE}; spark-session creation')

    builder = (
        SparkSession.builder
            .appName('WikimediaPipeline')
            .master(SPARK_MASTER)
            .config('spark.driver.memory', SPARK_DRIVER_MEMORY)
            .config('spark.sql.shuffle.partitions', SPARK_SHUFFLE_PARTITIONS)
            .config('spark.sql.session.timeZone', 'UTC')
            .config('spark.sql.extensions',
                    'io.delta.sql.DeltaSparkSessionExtension')
            .config('spark.sql.catalog.spark_catalog',
                    'org.apache.spark.sql.delta.catalog.DeltaCatalog')
            .config('spark.eventLog.enabled', 'true')
            .config('spark.eventLog.dir', 'file:///app/data/spark-events')
            .config('spark.eventLog.compress', 'true')
            .config('spark.databricks.delta.snapshotPartitions', 
                    str(DELTA_SNAPSHOT_PARTITIONS))
    )

    spark = configure_spark_with_delta_pip(builder).getOrCreate()

    # logging.info(spark.conf.get(
    #     'spark.databricks.delta.snapshotPartitions',
    #     'not explicitly configured'
    # ))

    logging.info('spark configured')

    try:
        if not BENCHMARK_MODE:
            logging.info(f'collecting {MAX_EVENTS} events from wiki api')

            start = time.perf_counter()
            collect_data(COLLECTOR_CHECKPOINT_PATH, RAW_DATA_DIR, MAX_EVENTS)

            logging.info(f'collected {MAX_EVENTS} events in '
                        f'{time.perf_counter() - start:.2f} seconds')

        logging.info('starting raw events processing')

        start = time.perf_counter()
        bronze_to_silver(spark, RAW_DATA_DIR, SILVER_DATA_DIR, MANIFEST_PATH)

        logging.info(f'silver processing completed {SILVER_DATA_DIR} in '
                     f'{time.perf_counter() - start:.2f} seconds')

        logging.info('starting data marts calculation')

        start = time.perf_counter()
        silver_to_gold(spark, SILVER_DATA_DIR, GOLD_DATA_DIR, 
                       SILVER_VERSION_CHECKPOINT_PATH)

        logging.info(f'marts calculation completed to {GOLD_DATA_DIR} in '
                     f'{time.perf_counter() - start:.2f} seconds')

        if not BENCHMARK_MODE:
            logging.info('starting cleanup')

            start = time.perf_counter()
            deleted_files = cleanup_raw_files(RAW_DATA_DIR, RETENTION_DAYS)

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