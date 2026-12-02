import json
import logging
import time
import requests

from pathlib import Path

from src.kafka_producer import create_kafka_producer, KafkaEventProducer
from src.config import KAFKA_BOOTSTRAP_SERVERS, KAFKA_TOPIC
from src.s3_storage import S3Storage


URL = 'https://stream.wikimedia.org/v2/stream/recentchange'

headers = {
    'User-Agent': 'WikimediaPipeline/0.1 (contact: carbon340@gmail.com)',
    'Accept': 'text/event-stream',
}


def collect(storage: S3Storage, checkpoint_key: str, max_events: int = 30) -> None:
    '''
    Collects streaming data from Wikimedia and sends it to Kafka.
    '''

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
    
    while count < max_events and attempts < 5:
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

                for line in response.iter_lines(decode_unicode=True):                        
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

                    if not line:
                        pending_data = []
                        pending_event_id = None

                    if count >= max_events:
                        break

                if count < max_events:
                    logging.warning('stream closed unexpectedly')
                    attempts += 1
                    if attempts < 5:
                        time.sleep(5)

        except requests.RequestException:
            kafka_producer.flush()
            logging.exception('connection failed')
            attempts += 1
            if attempts < 5:
                time.sleep(5)

    if count < max_events:
        kafka_producer.flush()
        err_description = f'retry limit reached: collected {count} events'
        logging.error(err_description)
        raise ConnectionError(err_description)

    kafka_producer.flush()
    storage.write_json(checkpoint_key, {'last_event_id': last_event_id})
