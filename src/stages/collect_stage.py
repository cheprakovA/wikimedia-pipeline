import logging

from src.config import (
    COLLECTOR_MAX_EVENTS_PER_SECOND,
    S3_BUCKET,
    STREAMING_COLLECTOR_CHECKPOINT_KEY,
)
from src.logging_config import configure_logging
from src.s3_storage import S3Storage, create_s3_client
from src.streaming_collector import collect

logger = logging.getLogger(__name__)


def run():
    client = create_s3_client()
    storage = S3Storage(client, S3_BUCKET)
    logger.info('starting continuous event collection')

    events_collected = collect(
        storage=storage,
        checkpoint_key=STREAMING_COLLECTOR_CHECKPOINT_KEY,
        max_events_per_second=COLLECTOR_MAX_EVENTS_PER_SECOND,
    )

    logger.info(f'collected {events_collected} events')


if __name__ == '__main__':
    configure_logging()
    run()
