import json
import logging
import socket

from confluent_kafka import Consumer, Producer

logger = logging.getLogger(__name__)


def create_kafka_producer(bootstrap_servers: str) -> Producer:
    conf = {
        'bootstrap.servers': bootstrap_servers,
        'client.id': socket.gethostname(),
        'enable.idempotence': True,
        'message.timeout.ms': 5000,
        'acks': 'all',
    }
    return Producer(conf)


def create_kafka_consumer(bootstrap_servers: str) -> Consumer:
    conf = {
        'bootstrap.servers': bootstrap_servers,
        'group.id': 'kafka-monitoring',
        'enable.auto.commit': False,
    }
    return Consumer(conf)


class KafkaEventProducer:
    def __init__(self, producer: Producer, topic: str):
        self.producer = producer
        self.topic = topic
        self.delivery_errors = []

    def send(self, event: dict) -> None:
        key = event.get('wiki')
        callback = self._on_delivery

        self.producer.produce(self.topic, value=json.dumps(event), key=key, callback=callback)

        self.producer.poll(0)

    def flush(self) -> None:
        remaining = self.producer.flush(timeout=10)

        if remaining > 0 or self.delivery_errors:
            raise RuntimeError(f'{remaining} messages not delivered')

    def _on_delivery(self, err, msg) -> None:
        if err is not None:
            self.delivery_errors.append((msg, err))
            logger.error(f'failed to deliver message: {msg}: {err}')
        else:
            logger.debug(
                f'message produced with partition {msg.partition()}; offset {msg.offset()}'
            )
