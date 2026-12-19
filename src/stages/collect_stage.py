import logging

from src.streaming_collector import collect
from src.s3_storage import create_s3_client, S3Storage
from src.config import (
    S3_BUCKET,  
    COLLECTOR_MAX_EVENTS_PER_SECOND,
    STREAMING_COLLECTOR_CHECKPOINT_KEY
)


logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s %(levelname)s %(name)s %(message)s'
)


def run():
    client = create_s3_client()
    storage = S3Storage(client, S3_BUCKET)

    logging.info(f'starting continuous event collection')

    events_collected = collect(
        storage=storage, 
        checkpoint_key=STREAMING_COLLECTOR_CHECKPOINT_KEY,
        max_events_per_second=COLLECTOR_MAX_EVENTS_PER_SECOND
    )

    logging.info(f'collected {events_collected} events')


if __name__ == '__main__':
    run()