from os import getenv

# ---------------- Helpers ----------------


def get_positive_int(name: str, default: int) -> int:
    try:
        env_var = int(getenv(name, str(default)))
    except ValueError:
        raise ValueError(f'{name} must be a positive integer') from None

    if env_var <= 0:
        raise ValueError(f'{name} must be a positive integer')

    return env_var


def to_s3_path(key: str) -> str:
    return f's3a://{S3_BUCKET}/{key.strip("/")}'


# ---------------- S3 ----------------

S3_BUCKET = getenv('S3_BUCKET', 'wikimedia')

S3_ENDPOINT = getenv('S3_ENDPOINT', 'http://localhost:8333')


# ---------------- Spark ----------------

SPARK_MASTER = getenv('SPARK_MASTER', 'local[2]')

SPARK_DRIVER_MEMORY = getenv('SPARK_DRIVER_MEMORY', '1g')

SPARK_SHUFFLE_PARTITIONS = get_positive_int('SPARK_SHUFFLE_PARTITIONS', 2)

SPARK_EVENT_LOG_DIR = getenv('SPARK_EVENT_LOG_DIR', 'file:///app/data/spark-events')

DELTA_SNAPSHOT_PARTITIONS = get_positive_int('DELTA_SNAPSHOT_PARTITIONS', 2)


# ---------------- Kafka ----------------

KAFKA_BOOTSTRAP_SERVERS = getenv('KAFKA_BOOTSTRAP_SERVERS', 'localhost:9092')

KAFKA_TOPIC = getenv('KAFKA_TOPIC', 'wikimedia.recentchange')


# ---------------- Collector ----------------

COLLECTOR_MAX_EVENTS_PER_SECOND = get_positive_int('COLLECTOR_MAX_EVENTS_PER_SECOND', 100)

COLLECTOR_CHECKPOINT_KEY = getenv('COLLECTOR_CHECKPOINT_KEY', 'checkpoints/collector.json')

STREAMING_COLLECTOR_CHECKPOINT_KEY = getenv(
    'STREAMING_COLLECTOR_CHECKPOINT_KEY', 'checkpoints/streaming_collector.json'
)


# ---------------- Analytics ----------------

SPIKE_HISTORY_SIZE = get_positive_int('SPIKE_HISTORY_SIZE', 3)

TOP_RANK_N = get_positive_int('TOP_RANK_N', 10)

RETENTION_DAYS = get_positive_int('RETENTION_DAYS', 7)

BENCHMARK_MODE = getenv('BENCHMARK_MODE', 'false') == 'true'


# ---------------- Batch Data ----------------

RAW_DATA_PREFIX = getenv('RAW_DATA_PREFIX', 'data/raw/')

SILVER_DATA_KEY = getenv('SILVER_DATA_KEY', 'data/silver')
SILVER_DATA_PREFIX = f'{SILVER_DATA_KEY.rstrip("/")}/'
SILVER_DATA_S3_PATH = to_s3_path(SILVER_DATA_KEY)

GOLD_DATA_KEY = getenv('GOLD_DATA_KEY', 'data/gold')
GOLD_DATA_PREFIX = f'{GOLD_DATA_KEY.rstrip("/")}/'
GOLD_DATA_S3_PATH = to_s3_path(GOLD_DATA_KEY)


# ---------------- Streaming Data ----------------

BRONZE_STREAMING_DATA_KEY = getenv('BRONZE_STREAMING_DATA_KEY', 'data/bronze_streaming')
BRONZE_STREAMING_PREFIX = f'{BRONZE_STREAMING_DATA_KEY.rstrip("/")}/'
BRONZE_STREAMING_DATA_S3_PATH = to_s3_path(BRONZE_STREAMING_DATA_KEY)

SILVER_STREAMING_DATA_KEY = getenv('SILVER_STREAMING_DATA_KEY', 'data/silver_streaming')
SILVER_STREAMING_DATA_S3_PATH = to_s3_path(SILVER_STREAMING_DATA_KEY)

GOLD_STREAMING_DATA_KEY = getenv('GOLD_STREAMING_DATA_KEY', 'data/gold_streaming')
GOLD_STREAMING_DATA_S3_PATH = to_s3_path(GOLD_STREAMING_DATA_KEY)


# ---------------- Batch Checkpoints ----------------

MANIFEST_KEY = getenv('MANIFEST_KEY', 'checkpoints/bronze_to_silver.json')

GOLD_CHECKPOINT_KEY = getenv('GOLD_CHECKPOINT_KEY', 'checkpoints/silver_to_gold.json')

TOP_EDITED_PAGES_CHECKPOINT_KEY = getenv(
    'TOP_EDITED_PAGES_CHECKPOINT_KEY', 'checkpoints/top_edited_pages.json'
)

ACTIVITY_SPIKES_CHECKPOINT_KEY = getenv(
    'ACTIVITY_SPIKES_CHECKPOINT_KEY', 'checkpoints/activity_spikes.json'
)


# ---------------- Streaming Checkpoints ----------------

KAFKA_BRONZE_CHECKPOINT_KEY = getenv('KAFKA_BRONZE_CHECKPOINT_KEY', 'checkpoints/kafka_to_bronze')
KAFKA_BRONZE_CHECKPOINT_S3_PATH = to_s3_path(KAFKA_BRONZE_CHECKPOINT_KEY)

BRONZE_SILVER_CHECKPOINT_KEY = getenv(
    'BRONZE_SILVER_CHECKPOINT_KEY', 'checkpoints/bronze_to_silver'
)
BRONZE_SILVER_CHECKPOINT_S3_PATH = to_s3_path(BRONZE_SILVER_CHECKPOINT_KEY)

SILVER_GOLD_CHECKPOINT_KEY = getenv(
    'SILVER_GOLD_CHECKPOINT_KEY', 'checkpoints/silver_to_gold'
).rstrip('/')
SILVER_GOLD_CHECKPOINT_S3_PATH = to_s3_path(SILVER_GOLD_CHECKPOINT_KEY)


# ---------------- Gold Streaming Checkpoints ----------------

HOURLY_CHANGES_CHECKPOINT_KEY = getenv(
    'HOURLY_CHANGES_CHECKPOINT_KEY', f'{SILVER_GOLD_CHECKPOINT_KEY}/hourly_changes'
)
HOURLY_CHANGES_CHECKPOINT_S3_PATH = to_s3_path(HOURLY_CHANGES_CHECKPOINT_KEY)

HOURLY_BOT_ACTIVITY_CHECKPOINT_KEY = getenv(
    'HOURLY_BOT_ACTIVITY_CHECKPOINT_KEY',
    f'{SILVER_GOLD_CHECKPOINT_KEY}/hourly_bot_activity',
)
HOURLY_BOT_ACTIVITY_CHECKPOINT_S3_PATH = to_s3_path(HOURLY_BOT_ACTIVITY_CHECKPOINT_KEY)

PAGE_EDIT_COUNTS_CHECKPOINT_KEY = getenv(
    'PAGE_EDIT_COUNTS_CHECKPOINT_KEY', f'{SILVER_GOLD_CHECKPOINT_KEY}/page_edit_counts'
)
PAGE_EDIT_COUNTS_CHECKPOINT_S3_PATH = to_s3_path(PAGE_EDIT_COUNTS_CHECKPOINT_KEY)


# --------------------- CDF Checkpoints ---------------------

SILVER_GOLD_CDF_CHECKPOINT_KEY = getenv(
    'SILVER_GOLD_CDF_CHECKPOINT_KEY',
    f'{SILVER_GOLD_CHECKPOINT_KEY}/silver_gold_cdf.json',
)
TOP_EDITED_PAGES_CDF_CHECKPOINT_KEY = getenv(
    'TOP_EDITED_PAGES_CDF_CHECKPOINT_KEY',
    f'{SILVER_GOLD_CHECKPOINT_KEY}/top_edited_pages_cdf.json',
)
ACTIVITY_SPIKES_CDF_CHECKPOINT_KEY = getenv(
    'ACTIVITY_SPIKES_CDF_CHECKPOINT_KEY',
    f'{SILVER_GOLD_CHECKPOINT_KEY}/activity_spikes_cdf.json',
)


# ----------------------- CDF Data --------------------------

GOLD_CDF_DATA_KEY = getenv('GOLD_CDF_DATA_KEY', 'data/gold_cdf')
GOLD_CDF_PREFIX = f'{GOLD_CDF_DATA_KEY.rstrip("/")}/'
GOLD_CDF_DATA_S3_PATH = to_s3_path(GOLD_CDF_DATA_KEY)

LATE_EVENTS_DATA_KEY = getenv('LATE_EVENTS_DATA_KEY', 'data/silver_late_events')
LATE_EVENTS_PREFIX = f'{LATE_EVENTS_DATA_KEY.rstrip("/")}/'
LATE_EVENTS_DATA_S3_PATH = to_s3_path(LATE_EVENTS_DATA_KEY)
