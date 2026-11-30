from pyspark.sql import DataFrame, SparkSession

from src.config import KAFKA_BOOTSTRAP_SERVERS, KAFKA_TOPIC


def run_pipeline(spark: SparkSession, bronze_path: str, checkpoint_path: str) -> None:
    '''
    Reads streaming data from Kafka and writes it to a Delta table in the bronze layer.
    '''

    df: DataFrame = spark.readStream.format('kafka') \
        .option('kafka.bootstrap.servers', KAFKA_BOOTSTRAP_SERVERS) \
        .option('subscribe', KAFKA_TOPIC) \
        .option('startingOffsets', 'earliest') \
        .load()
    
    df = df.selectExpr(
        'cast(key as string) as key', 
        'cast(value as string) as raw_json',
        'topic',
        'partition', 
        'offset', 
        'timestamp as kafka_timestamp'
    )

    query = df.writeStream \
        .format('delta') \
        .outputMode('append') \
        .option('checkpointLocation', checkpoint_path) \
        .trigger(availableNow=True) \
        .start(bronze_path)

    query.awaitTermination()
