import logging
import os
from pathlib import Path
import time

from delta import configure_spark_with_delta_pip
from pyspark.sql import SparkSession

from src.collector import collect
from src.bronze_to_silver import run_pipeline as bronze_to_silver
from src.silver_to_gold import run_pipeline as silver_to_gold
from src.retention import cleanup_raw_files

from src.s3_storage import S3Storage, create_s3_client

from src.config import (SPIKE_HISTORY_SIZE,
                        TOP_RANK_N,
                        MAX_EVENTS, 
                        SPARK_MASTER, 
                        SPARK_DRIVER_MEMORY, 
                        SPARK_SHUFFLE_PARTITIONS,
                        RETENTION_DAYS,
                        DELTA_SNAPSHOT_PARTITIONS,
                        BENCHMARK_MODE,
                        S3_ENDPOINT,
                        S3_BUCKET,
                        RAW_DATA_PREFIX,
                        SILVER_DATA_S3_PATH,
                        GOLD_DATA_S3_PATH,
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
        ]
    ).getOrCreate()

    logging.info('spark configured')

    try:
        client = create_s3_client()
        storage = S3Storage(client, S3_BUCKET)
        
        if not BENCHMARK_MODE:
            logging.info(f'collecting {MAX_EVENTS} events from wiki api')

            start = time.perf_counter()
            collect(
                storage=storage, 
                checkpoint_key=COLLECTOR_CHECKPOINT_KEY, 
                raw_data_dir=RAW_DATA_DIR, 
                prefix=RAW_DATA_PREFIX, 
                max_events=MAX_EVENTS
            )

            logging.info(f'collected {MAX_EVENTS} events in '
                         f'{time.perf_counter() - start:.2f} seconds')

        logging.info('starting raw events processing')

        start = time.perf_counter()
        bronze_to_silver(
            storage=storage, 
            spark=spark, 
            input_path=RAW_DATA_PREFIX, 
            output_path=SILVER_DATA_S3_PATH, 
            checkpoint_key=MANIFEST_KEY
        )

        logging.info(f'silver processing completed in '
                     f'{time.perf_counter() - start:.2f} seconds')

        logging.info('starting data marts calculation')

        start = time.perf_counter()
        silver_to_gold(
            storage=storage,
            spark=spark, 
            input_path=SILVER_DATA_S3_PATH, 
            output_path=GOLD_DATA_S3_PATH, 
            checkpoint_key=GOLD_CHECKPOINT_KEY,
            history_size=SPIKE_HISTORY_SIZE,
            top_n=TOP_RANK_N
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