import json
import logging
from enum import Enum

from confluent_kafka import TopicPartition, KafkaException
from confluent_kafka.admin import ClusterMetadata

from src.kafka_client import create_kafka_consumer
from src.checkpoins import get_latest_committed_batch_id
from src.s3_storage import create_s3_client, S3Storage
from src.config import (
    KAFKA_BRONZE_CHECKPOINT_KEY,
    KAFKA_BOOTSTRAP_SERVERS, 
    KAFKA_TOPIC,
    S3_BUCKET
)


logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s %(levelname)s %(name)s %(message)s'
)


class State(Enum):
    OK = 1
    DATA_LOSS = 2
    INVALID_OFFSET = 3
    UNKNOWN = 4


def get_partition_boundaries() -> dict[int, tuple[int, int]]: 
    partition_boundaries = {}
    consumer = create_kafka_consumer(KAFKA_BOOTSTRAP_SERVERS)

    try:
        metadata: ClusterMetadata = consumer.list_topics(
            KAFKA_TOPIC, timeout=10
        )

        if metadata.topics[KAFKA_TOPIC].error is not None:
            raise KafkaException(metadata.topics[KAFKA_TOPIC].error)

        partitions = metadata.topics[KAFKA_TOPIC].partitions

        for partition_index in partitions.keys():
            earliest, latest = consumer.get_watermark_offsets(
                TopicPartition(KAFKA_TOPIC, partition_index),
                timeout=10
            )

            partition_boundaries[partition_index] = (earliest, latest)
    finally:
        consumer.close()

    return partition_boundaries


def get_committed_kafka_offsets(storage: S3Storage) -> dict[int, int] | None:
    max_batch_id = get_latest_committed_batch_id(
        storage, KAFKA_BRONZE_CHECKPOINT_KEY
    )

    if max_batch_id is None:
        return

    committed_offset_raw = storage.read_text(
        f'{KAFKA_BRONZE_CHECKPOINT_KEY}/offsets/{max_batch_id}'
    )

    committed_offset = None

    if committed_offset_raw is not None:
        committed_offset = json.loads(
            committed_offset_raw.split('\n')[2]
        )

        committed_offset = {
            int(k): v 
            for k, v in committed_offset[KAFKA_TOPIC].items()
        }
    else:
        raise RuntimeError('commit exists, but offset file is missing')

    return committed_offset


def calculate_partition_lag(
    earliest: int,
    latest: int,
    committed: int | None
) -> dict[int | None]:
    res = {
        'state': State.UNKNOWN,
        'earliest': earliest,
        'latest': latest,
        'committed': committed,
        'lag': None,
        'retention_gap': None
    }

    if committed is not None:
        lag = latest - committed
        retention_gap = max(0, earliest - committed)

        res['lag'] = lag
        res['retention_gap'] = retention_gap

        if lag < 0: 
            res['state'] = State.INVALID_OFFSET
        elif retention_gap > 0: 
            res['state'] = State.DATA_LOSS
        else:
            res['state'] = State.OK

    return res



def calculate_kafka_lag(storage: S3Storage) -> dict[int, dict[int | None]]:
    committed_kafka_offsets = get_committed_kafka_offsets(storage)
    partition_boundaries = get_partition_boundaries()

    result = {}

    for partition_id, boundaries in partition_boundaries.items():
        result[partition_id] = calculate_partition_lag(
            boundaries[0],
            boundaries[1],
            (
                None if committed_kafka_offsets is None
                else committed_kafka_offsets[partition_id]
            )
        )
    
    return result


def run() -> None:
    client = create_s3_client()
    storage = S3Storage(client, S3_BUCKET)

    kafka_lag = calculate_kafka_lag(storage)
    
    for partition_id, lag in kafka_lag.items():
        logging.info(f'partition<{partition_id}>; lag<{lag}>')


if __name__ == '__main__':
    run()