import logging
import os
from pathlib import Path
import time

from delta import configure_spark_with_delta_pip
from pyspark.sql import SparkSession

from src.collector import collect_data
from src.bronze_to_silver import run_pipeline as bronze_to_silver
from src.silver_to_gold import run_pipeline as silver_to_gold
from src.retention import cleanup_raw_files

from src.s3_storage import S3Storage, create_s3_client

from src.config import (MAX_EVENTS, 
                        SPARK_MASTER, 
                        SPARK_DRIVER_MEMORY, 
                        SPARK_SHUFFLE_PARTITIONS,
                        RETENTION_DAYS,
                        DELTA_SNAPSHOT_PARTITIONS,
                        BENCHMARK_MODE,
                        S3_ENDPOINT,
                        S3_BUCKET,
                        RAW_DATA_PREFIX,
                        SILVER_DATA_PREFIX,
                        GOLD_DATA_PREFIX,
                        GOLD_CHECKPOINT_KEY,
                        COLLECTOR_CHECKPOINT_KEY,
                        MANIFEST_KEY)


RAW_DATA_DIR = Path('data/raw')
RAW_DATA_DIR.mkdir(parents=True, exist_ok=True)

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
            .config('spark.hadoop.fs.s3a.endpoint', S3_ENDPOINT)
            .config('spark.hadoop.fs.s3a.endpoint.region', 'us-east-1')
            .config('spark.hadoop.fs.s3a.path.style.access', 'true')
            .config('spark.hadoop.fs.s3a.connection.ssl.enabled', 'false')
            .config(
                'spark.hadoop.fs.s3a.aws.credentials.provider',
                'software.amazon.awssdk.auth.credentials.EnvironmentVariableCredentialsProvider'
            )
    )

    spark = configure_spark_with_delta_pip(
        builder, 
        extra_packages=[
            'org.apache.hadoop:hadoop-aws:3.4.2',
            # 'org.apache.spark:spark-sql-kafka-0-10_2.13:4.1.4'
        ]
    ).getOrCreate()

    logging.info('spark configured')

    client = create_s3_client()
    storage = S3Storage(client, S3_BUCKET)

    try:
        if not BENCHMARK_MODE:
            logging.info(f'collecting {MAX_EVENTS} events from wiki api')

            start = time.perf_counter()
            collect_data(
                storage, 
                COLLECTOR_CHECKPOINT_KEY, 
                RAW_DATA_DIR, 
                RAW_DATA_PREFIX, 
                MAX_EVENTS
            )

            logging.info(f'collected {MAX_EVENTS} events in '
                         f'{time.perf_counter() - start:.2f} seconds')

        logging.info('starting raw events processing')

        start = time.perf_counter()
        bronze_to_silver(
            storage, 
            spark, 
            RAW_DATA_PREFIX, 
            SILVER_DATA_PREFIX, 
            MANIFEST_KEY
        )

        logging.info(f'silver processing completed in '
                     f'{time.perf_counter() - start:.2f} seconds')

        logging.info('starting data marts calculation')

        start = time.perf_counter()
        silver_to_gold(
            storage,
            spark, 
            SILVER_DATA_PREFIX, 
            GOLD_DATA_PREFIX, 
            GOLD_CHECKPOINT_KEY
        )

        logging.info(f'marts calculation completed in '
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