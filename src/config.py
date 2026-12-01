from os import getenv
from pathlib import Path


def get_positive_int(name: str, default: int) -> int:

    try:
        env_var = int(getenv(name, default))
    except ValueError:
        raise ValueError(f'{name} must be a positive integer')

    if env_var <= 0:
        raise ValueError(f'{name} must be a positive integer')

    return env_var


SPIKE_HISTORY_SIZE = get_positive_int('SPIKE_HISTORY_SIZE', 3)

TOP_RANK_N = get_positive_int('TOP_RANK_N', 10)

MAX_EVENTS = get_positive_int('MAX_EVENTS', 30)

RETENTION_DAYS = get_positive_int('RETENTION_DAYS', 7)

SPARK_MASTER = getenv('SPARK_MASTER', 'local[2]')

SPARK_DRIVER_MEMORY = getenv('SPARK_DRIVER_MEMORY', '1g')

SPARK_SHUFFLE_PARTITIONS = get_positive_int('SPARK_SHUFFLE_PARTITIONS', 2)

SPARK_EVENT_LOG_DIR = getenv('SPARK_EVENT_LOG_DIR', 'file:///app/data/spark-events')

DELTA_SNAPSHOT_PARTITIONS = get_positive_int('DELTA_SNAPSHOT_PARTITIONS', 2)

BENCHMARK_MODE = getenv('BENCHMARK_MODE', 'false') == 'true'

BRONZE_STREAMING_PREFIX = getenv('BRONZE_STREAMING_PREFIX', 
                                   'data/bronze_streaming/')

SILVER_DATA_PREFIX = getenv('SILVER_DATA_PREFIX', 'data/silver/')

GOLD_DATA_PREFIX = getenv('GOLD_DATA_PREFIX', 'data/gold/')

MANIFEST_KEY = getenv('MANIFEST_KEY', 'checkpoints/bronze_to_silver.json')

GOLD_CHECKPOINT_KEY = getenv('GOLD_CHECKPOINT_KEY', 
                             'checkpoints/silver_to_gold.json')

COLLECTOR_CHECKPOINT_KEY = getenv('COLLECTOR_CHECKPOINT_KEY',
                                  'checkpoints/collector.json')

KAFKA_BRONZE_CHECKPOINT_S3_PATH = getenv('KAFKA_BRONZE_CHECKPOINT_S3_PATH',
                                 's3a://wikimedia/checkpoints/kafka_to_bronze')

BRONZE_SILVER_CHECKPOINT_S3_PATH = getenv('BRONZE_SILVER_CHECKPOINT_S3_PATH',
                                 's3a://wikimedia/checkpoints/bronze_to_silver')

SILVER_GOLD_CHECKPOINT_S3_PATH = getenv('SILVER_GOLD_CHECKPOINT_S3_PATH',
                                        's3a://wikimedia/checkpoints/silver_to_gold')

HOURLY_CHANGES_CHECKPOINT_S3_PATH = getenv(
    'HOURLY_CHANGES_CHECKPOINT_S3_PATH',
    SILVER_GOLD_CHECKPOINT_S3_PATH + '/hourly_changes'
)

HOURLY_BOT_ACTIVITY_CHECKPOINT_S3_PATH = getenv(
    'HOURLY_BOT_ACTIVITY_CHECKPOINT_S3_PATH',
    SILVER_GOLD_CHECKPOINT_S3_PATH + '/hourly_bot_activity'
)

PAGE_EDIT_COUNTS_CHECKPOINT_S3_PATH = getenv(
    'PAGE_EDIT_COUNTS_CHECKPOINT_S3_PATH',
    SILVER_GOLD_CHECKPOINT_S3_PATH + '/page_edit_counts'
)

S3_BUCKET = getenv('S3_BUCKET', 'wikimedia')

S3_ENDPOINT = getenv('S3_ENDPOINT', 'http://localhost:8333')

RAW_DATA_PREFIX = getenv('RAW_DATA_PREFIX', 'data/raw/')

KAFKA_BOOTSTRAP_SERVERS = getenv('KAFKA_BOOTSTRAP_SERVERS', 'localhost:9092')

KAFKA_TOPIC = getenv('KAFKA_TOPIC', 'wikimedia.recentchange')

STREAMING_COLLECTOR_CHECKPOINT_KEY = getenv(
    'STREAMING_COLLECTOR_CHECKPOINT_KEY', 
    'checkpoints/streaming_collector.json'
)

TOP_EDITED_PAGES_CHECKPOINT_KEY = getenv(
    'TOP_EDITED_PAGES_CHECKPOINT_KEY',
    'checkpoints/top_edited_pages.json'
)

ACTIVITY_SPIKES_CHECKPOINT_KEY = getenv(
    'ACTIVITY_SPIKES_CHECKPOINT_KEY',
    'checkpoints/activity_spikes.json'
)

BRONZE_STREAMING_DATA_S3_PATH = getenv('BRONZE_STREAMING_DATA_S3_PATH', 
                                       's3a://wikimedia/data/bronze_streaming')

SILVER_STREAMING_DATA_S3_PATH = getenv('SILVER_STREAMING_DATA_S3_PATH',
                                        's3a://wikimedia/data/silver_streaming')

GOLD_STREAMING_DATA_S3_PATH = getenv('GOLD_STREAMING_DATA_S3_PATH',
                                     's3a://wikimedia/data/gold_streaming')

SILVER_DATA_S3_PATH = getenv('SILVER_DATA_S3_PATH', 's3a://wikimedia/data/silver')

GOLD_DATA_S3_PATH = getenv('GOLD_DATA_S3_PATH', 's3a://wikimedia/data/gold')
