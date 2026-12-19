import json
import logging
import time
import requests
import signal

from src.kafka_client import create_kafka_producer, KafkaEventProducer
from src.config import KAFKA_BOOTSTRAP_SERVERS, KAFKA_TOPIC
from src.s3_storage import S3Storage


URL = 'https://stream.wikimedia.org/v2/stream/recentchange'

headers = {
    'User-Agent': 'WikimediaPipeline/0.1 (contact: carbon340@gmail.com)',
    'Accept': 'text/event-stream',
}


logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s %(levelname)s %(message)s',
)


def save_checkpoint(
        kafka_producer: KafkaEventProducer,
        storage: S3Storage,
        checkpoint_key: str,
        last_event_id: str | None
) -> None:
    kafka_producer.flush()
    storage.write_json(
        checkpoint_key,
        {'last_event_id': last_event_id}
    )

    logging.info('checkpoint saved: %s', last_event_id)



def collect(
    storage: S3Storage,
    checkpoint_key: str,
    max_events_per_second: int = 100
) -> int:
    '''
    Collects streaming data from Wikimedia and sends it to Kafka.
    '''

    if max_events_per_second <= 0:
        raise ValueError('max_events_per_second must be positive')

    producer = create_kafka_producer(KAFKA_BOOTSTRAP_SERVERS)
    kafka_producer = KafkaEventProducer(producer, KAFKA_TOPIC)

    checkpoint = storage.read_json(checkpoint_key)

    last_event_id = (
        checkpoint['last_event_id']
        if checkpoint is not None
        else None
    )

    attempts = 0
    count = 0
    total_count = 0

    stop_requested = False

    def handle_shutdown(signum, frame):
        nonlocal stop_requested
        stop_requested = True

    signal.signal(signal.SIGTERM, handle_shutdown)
    signal.signal(signal.SIGINT, handle_shutdown)

    while attempts < 5 and not stop_requested:
        pending_event_id = None
        pending_data = []
        request_headers = headers.copy()

        if last_event_id is not None:
            request_headers['Last-Event-ID'] = last_event_id

        logging.debug(f'last_event_id: {last_event_id}')
        
        try:
            with requests.get(
                URL,
                headers=request_headers,
                stream=True, 
                timeout=(5, 30)
            ) as response:
                if response.status_code >= 400:
                    logging.error(response.text)
                
                response.raise_for_status()
                iter_response = response.iter_lines(decode_unicode=False, delimiter=b'\n')

                rate_count = 0
                started = time.monotonic()

                for raw_line in iter_response:
                    line = raw_line.decode('utf-8').removesuffix('\r')

                    if stop_requested:
                        break
                        
                    if line.startswith('id:'):
                        pending_event_id = line[3:].removeprefix(' ')

                    if line.startswith('data:'):
                        pending_data.append(line[5:].removeprefix(' '))

                    if not line and pending_data:
                        event = json.loads('\n'.join(pending_data))

                        if 'wiki' not in event:
                            logging.error(
                                'Event without wiki: keys=%s, schema=%s, type=%s',
                                list(event.keys()),
                                event.get('$schema'),
                                event.get('type')
                            )

                        kafka_producer.send(event)

                        if pending_event_id is not None:
                            last_event_id = pending_event_id

                        attempts = 0
                        count += 1
                        rate_count += 1

                        if rate_count >= max_events_per_second:
                            time.sleep(max(0, 1 - (time.monotonic() - started)))
                            started = time.monotonic()
                            rate_count = 0

                    if not line:
                        pending_data = []
                        pending_event_id = None

                    if count >= 1000:
                        save_checkpoint(
                            kafka_producer,
                            storage,
                            checkpoint_key,
                            last_event_id
                        )
                        total_count += count
                        count = 0

                save_checkpoint(
                    kafka_producer,
                    storage,
                    checkpoint_key,
                    last_event_id
                )

                total_count += count
                count = 0

                if stop_requested:
                    return total_count
                
                attempts += 1

                if attempts < 5:
                    time.sleep(5)

        except requests.RequestException:
            save_checkpoint(
                kafka_producer,
                storage,
                checkpoint_key,
                last_event_id
            )

            total_count += count
            count = 0

            if stop_requested:
                return total_count

            logging.exception('connection failed')
            attempts += 1

            if attempts < 5:
                time.sleep(5)
    
    total_count += count

    if stop_requested:
        return total_count

    if attempts == 5:
        err_description = f'retry limit reached: collected {total_count} events'
        logging.error(err_description)
        raise ConnectionError(err_description)

    return total_count
