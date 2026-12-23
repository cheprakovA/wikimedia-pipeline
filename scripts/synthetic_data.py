from datetime import datetime, timezone

from pyspark.sql import SparkSession


batches = [
    [(i, '10:05') for i in range(1, 3)],
    [(i, '11:05') for i in range(3, 6)],
    [(i, '12:05') for i in range(6, 10)],
    [(i, '13:05') for i in range(10, 20)]
]

schema = '''
    wiki STRING,
    id LONG,
    title STRING,
    type STRING,
    bot BOOLEAN,
    event_timestamp TIMESTAMP
'''


def create_batch(spark: SparkSession, batch_id: int):
    rows = [
        (
            'enwiki',
            event_id,
            f'Test article {event_id % 2}',
            'edit',
            event_id % 2 == 0,
            datetime.fromisoformat(
                f'2026-11-26T{event_time}:00'
            ).replace(tzinfo=timezone.utc)
        )
        for event_id, event_time in batches[batch_id]
    ]

    return spark.createDataFrame(rows, schema)
