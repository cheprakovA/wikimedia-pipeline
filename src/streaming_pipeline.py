import logging
import time

from delta import configure_spark_with_delta_pip
from pyspark.sql import SparkSession

from src.streaming_collector import collect
from src.kafka_to_bronze import run_pipeline as kafka_to_bronze
from src.streaming_bronze_to_silver import run_pipeline as bronze_to_silver
from src.streaming_silver_to_gold import (
    run_pipeline as silver_to_gold,
    aggregate_hourly_changes,
    aggregate_hourly_bot_activity,
    aggregate_page_edit_counts,
    run_batch_mart,
    rank_top_edited_pages,
    detect_activity_spikes
)
from src.retention import (
    cleanup_delta_table, 
    cleanup_hourly_changes, 
    cleanup_silver_table
)
from src.s3_storage import S3Storage, create_s3_client
from src.config import (
    SPIKE_HISTORY_SIZE,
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
    STREAMING_COLLECTOR_CHECKPOINT_KEY,
    TOP_EDITED_PAGES_CHECKPOINT_KEY,
    ACTIVITY_SPIKES_CHECKPOINT_KEY,
    BRONZE_STREAMING_DATA_S3_PATH,
    SILVER_STREAMING_DATA_S3_PATH,
    GOLD_STREAMING_DATA_S3_PATH,
    KAFKA_BRONZE_CHECKPOINT_S3_PATH,
    BRONZE_SILVER_CHECKPOINT_S3_PATH,
    HOURLY_CHANGES_CHECKPOINT_S3_PATH,
    HOURLY_BOT_ACTIVITY_CHECKPOINT_S3_PATH,
    PAGE_EDIT_COUNTS_CHECKPOINT_S3_PATH
)


logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s %(levelname)s %(name)s %(message)s'
)


def run():
    logging.info('streaming_pipeline; '
                 f'benchmark mode: {BENCHMARK_MODE}; '
                 'spark-session creation;')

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
            'org.apache.spark:spark-sql-kafka-0-10_2.13:4.1.4'
        ]
    ).getOrCreate()

    logging.info('spark configured')

    try:
        client = create_s3_client()
        storage = S3Storage(client, S3_BUCKET)

        if not BENCHMARK_MODE:
            logging.info(f'collecting {MAX_EVENTS} events from wiki api to kafka')

            start = time.perf_counter()
            collect(
                storage=storage, 
                checkpoint_key=STREAMING_COLLECTOR_CHECKPOINT_KEY, 
                max_events=MAX_EVENTS
            )

            logging.info(f'collected {MAX_EVENTS} events in '
                         f'{time.perf_counter() - start:.2f} seconds')

        logging.info('kafka -> bronze processing')

        start = time.perf_counter()
        kafka_to_bronze(
            spark=spark,
            bronze_path=BRONZE_STREAMING_DATA_S3_PATH,
            checkpoint_path=KAFKA_BRONZE_CHECKPOINT_S3_PATH
        )

        logging.info(f'kafka -> bronze processing completed in '
                     f'{time.perf_counter() - start:.2f} seconds')

        start = time.perf_counter()
        bronze_is_consumed = bronze_to_silver(
            spark=spark, 
            bronze_path=BRONZE_STREAMING_DATA_S3_PATH, 
            silver_path=SILVER_STREAMING_DATA_S3_PATH, 
            checkpoint_path=BRONZE_SILVER_CHECKPOINT_S3_PATH
        )

        logging.info(f'bronze -> silver processing completed in '
                     f'{time.perf_counter() - start:.2f} seconds')

        logging.info('starting data marts calculation')

        start_data_marts = time.perf_counter()

        merge_condition = (
            'old_data.wiki = new_data.wiki AND ' \
            'old_data.window.start = new_data.window.start'
        )

        logging.info('starting hourly changes calculation')

        start = time.perf_counter()
        hourly_changes_watermark, hourly_changes_fully_consumed = silver_to_gold(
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
        hourly_bot_activity_watermark, hourly_bot_activity_fully_consumed = silver_to_gold(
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
        page_edit_counts_watermark, page_edit_counts_fully_consumed = silver_to_gold(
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

        logging.info('starting actiivity spikes calculation')
                                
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

        logging.info(f'marts calculation completed in '
                     f'{time.perf_counter() - start_data_marts:.2f} seconds')

        if bronze_is_consumed and not BENCHMARK_MODE:
            logging.info('starting bronze cleanup')
            
            start = time.perf_counter()
            cleanup_delta_table(
                spark=spark, 
                table_path=BRONZE_STREAMING_DATA_S3_PATH, 
                timestamp_column='kafka_timestamp',
                retention_days=RETENTION_DAYS
            )
            logging.info(f'bronze cleanup completed in '
                        f'{time.perf_counter() - start:.2f} seconds')

        if (
            hourly_changes_fully_consumed and
            hourly_bot_activity_fully_consumed and
            page_edit_counts_fully_consumed and
            hourly_changes_watermark is not None and
            hourly_bot_activity_watermark is not None and
            page_edit_counts_watermark is not None and
            not BENCHMARK_MODE
        ):
            logging.info('starting silver cleanup')

            min_watermark = min(
                hourly_changes_watermark, 
                hourly_bot_activity_watermark, 
                page_edit_counts_watermark
            )
            
            start = time.perf_counter()
            cleanup_silver_table(
                spark=spark, 
                table_path=SILVER_STREAMING_DATA_S3_PATH, 
                timestamp_column='event_timestamp',
                min_watermark=min_watermark,
                retention_days=RETENTION_DAYS
            )
            logging.info(f'silver cleanup completed in '
                        f'{time.perf_counter() - start:.2f} seconds')

        if hourly_bot_activity_watermark is not None and not BENCHMARK_MODE:
            logging.info('starting hourly bot activity cleanup')
            
            start = time.perf_counter()
            cleanup_delta_table(
                spark=spark, 
                table_path=GOLD_STREAMING_DATA_S3_PATH + '/hourly_bot_activity', 
                timestamp_column='window.start',
                watermark=hourly_bot_activity_watermark,
                retention_days=RETENTION_DAYS
            )
            logging.info(f'hourly bot activity cleanup completed in '
                        f'{time.perf_counter() - start:.2f} seconds')

        
        if page_edit_counts_watermark is not None and not BENCHMARK_MODE:
            logging.info('starting page edit counts cleanup')
            
            start = time.perf_counter()
            cleanup_delta_table(
                spark=spark, 
                table_path=GOLD_STREAMING_DATA_S3_PATH + '/page_edit_counts', 
                timestamp_column='window.start',
                watermark=page_edit_counts_watermark,
                retention_days=RETENTION_DAYS
            )
            logging.info(f'page edit counts cleanup completed in '
                        f'{time.perf_counter() - start:.2f} seconds')

        if not BENCHMARK_MODE:
            logging.info('starting activity spikes cleanup')

            start = time.perf_counter()
            cleanup_delta_table(
                spark=spark, 
                table_path=GOLD_STREAMING_DATA_S3_PATH + '/detect_activity_spikes', 
                timestamp_column='window.start',
                retention_days=RETENTION_DAYS
            )
            logging.info(f'activity spikes cleanup completed in '
                        f'{time.perf_counter() - start:.2f} seconds')

            logging.info('starting top edited pages cleanup')
            
            start = time.perf_counter()
            cleanup_delta_table(
                spark=spark, 
                table_path=GOLD_STREAMING_DATA_S3_PATH + '/top_edited_pages', 
                timestamp_column='window.start',
                retention_days=RETENTION_DAYS
            )
            logging.info(f'top edited pages cleanup completed in '
                        f'{time.perf_counter() - start:.2f} seconds')

        if hourly_changes_watermark is not None and not BENCHMARK_MODE:
            logging.info('starting hourly changes cleanup')

            start = time.perf_counter()
            cleanup_hourly_changes(
                spark=spark, 
                table_path=GOLD_STREAMING_DATA_S3_PATH + '/hourly_changes', 
                watermark=hourly_changes_watermark,
                retention_days=RETENTION_DAYS,
                history_size=SPIKE_HISTORY_SIZE
            )

            logging.info(f'hourly changes cleanup completed in '
                         f'{time.perf_counter() - start:.2f} seconds')

    except Exception:
        logging.exception('pipeline failed')
        raise

    finally:
        spark.stop()
        logging.info('spark stopped')


if __name__ == '__main__':
    run()