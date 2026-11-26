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
    

MAX_EVENTS = get_positive_int('MAX_EVENTS', 30)

RETENTION_DAYS = get_positive_int('RETENTION_DAYS', 7)

SPARK_MASTER = getenv('SPARK_MASTER', 'local[2]')

SPARK_DRIVER_MEMORY = getenv('SPARK_DRIVER_MEMORY', '1g')

SPARK_SHUFFLE_PARTITIONS = get_positive_int('SPARK_SHUFFLE_PARTITIONS', 2)

DELTA_SNAPSHOT_PARTITIONS = get_positive_int('DELTA_SNAPSHOT_PARTITIONS', 2)

BENCHMARK_MODE = getenv('BENCHMARK_MODE', 'false') == 'true'

BRONZE_STREAMING_PREFIX = getenv('BRONZE_STREAMING_PREFIX', 
                                   'data/bronze_streaming/')

SILVER_DATA_PREFIX = getenv('SILVER_DATA_PREFIX', 'data/silver/')

GOLD_DATA_PREFIX = getenv('GOLD_DATA_PREFIX', 'data/gold/')

S3_ENDPOINT = getenv('S3_ENDPOINT', 'http://localhost:8333')

MANIFEST_KEY = getenv('MANIFEST_KEY', 'checkpoints/bronze_to_silver.json')

GOLD_CHECKPOINT_KEY = getenv('GOLD_CHECKPOINT_KEY', 
                              'checkpoints/silver_to_gold.json')

COLLECTOR_CHECKPOINT_KEY = getenv('COLLECTOR_CHECKPOINT_KEY',
                                  'checkpoints/collector.json')

KAFKA_BRONZE_CHECKPOINT_S3_PATH = getenv('KAFKA_BRONZE_CHECKPOINT_S3_PATH',
                                 's3a://wikimedia/checkpoints/kafka_to_bronze')

BRONZE_SILVER_CHECKPOINT_S3_PATH = getenv('BRONZE_SILVER_CHECKPOINT_S3_PATH',
                                 's3a://wikimedia/checkpoints/bronze_to_silver')

S3_BUCKET = getenv('S3_BUCKET', 'wikimedia')

RAW_DATA_PREFIX = getenv('RAW_DATA_PREFIX', 'data/raw/')

KAFKA_BOOTSTRAP_SERVERS = getenv('KAFKA_BOOTSTRAP_SERVERS', 'localhost:9092')

KAFKA_TOPIC = getenv('KAFKA_TOPIC', 'wikimedia.recentchange')

STREAMING_CHECKPOINT_KEY = getenv('STREAMING_CHECKPOINT_KEY', 
                                   'checkpoints/streaming_collector.json')

BRONZE_STREAMING_DATA_S3_PATH = getenv('BRONZE_STREAMING_DATA_S3_PATH', 
                                       's3a://wikimedia/data/bronze_streaming')

SILVER_STREAMING_DATA_S3_PATH = getenv('SILVER_STREAMING_DATA_S3_PATH',
                                        's3a://wikimedia/data/silver_streaming')

SILVER_DATA_S3_PATH = getenv('SILVER_DATA_S3_PATH', 's3a://wikimedia/data/silver')

GOLD_DATA_S3_PATH = getenv('GOLD_DATA_S3_PATH', 's3a://wikimedia/data/gold')
