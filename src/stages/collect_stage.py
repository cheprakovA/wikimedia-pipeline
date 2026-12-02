import logging
import time

from src.streaming_collector import collect
from src.s3_storage import create_s3_client, S3Storage
from src.config import (
    S3_BUCKET,
    MAX_EVENTS,
    STREAMING_COLLECTOR_CHECKPOINT_KEY
)


logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s %(levelname)s %(name)s %(message)s'
)


def run():
    client = create_s3_client()
    storage = S3Storage(client, S3_BUCKET)

    logging.info(f'collecting {MAX_EVENTS} events from wiki api to kafka')

    start = time.perf_counter()
    collect(
        storage=storage, 
        checkpoint_key=STREAMING_COLLECTOR_CHECKPOINT_KEY, 
        max_events=MAX_EVENTS
    )

    logging.info(f'collected {MAX_EVENTS} events in '
                 f'{time.perf_counter() - start:.2f} seconds')


if __name__ == '__main__':
    run()