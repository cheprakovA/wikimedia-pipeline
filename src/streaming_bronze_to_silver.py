import logging

from delta import DeltaTable
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.functions import from_json
from pyspark.sql.types import (BooleanType, 
                               LongType, 
                               StringType, 
                               StructField, 
                               StructType)

from src.transformations import transform_bronze_to_silver

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s %(levelname)s %(message)s',
)

logging.getLogger('py4j').setLevel(logging.WARNING)
logging.getLogger('botocore').setLevel(logging.WARNING)
logging.getLogger('boto3').setLevel(logging.WARNING)
logging.getLogger('urllib3').setLevel(logging.WARNING)


BRONZE_SCHEMA = StructType([
    StructField('wiki',      StringType(),  True),
    StructField('id',        LongType(),    True),
    StructField('timestamp', LongType(),    True),
    StructField('title',     StringType(),  True),
    StructField('type',      StringType(),  True),
    StructField('bot',       BooleanType(), True),
])


def process_batch(batch_df: DataFrame, batch_id: int,
                  spark: SparkSession, output_path: str) -> None:
    is_delta = DeltaTable.isDeltaTable(spark, output_path)
    silver_df = transform_bronze_to_silver(batch_df)

    if is_delta:
        delta_table = DeltaTable.forPath(spark, output_path)
        delta_table.alias('old_data') \
            .merge(
                silver_df.alias('new_data'), 
                'old_data.wiki = new_data.wiki AND old_data.id = new_data.id'
            ) \
            .whenNotMatchedInsertAll() \
            .execute()
    else:
        silver_df.write \
            .format('delta') \
            .save(output_path)


def run_pipeline(spark, 
                 checkpoint_path: str, 
                 input_path: str, 
                 output_path: str) -> None:
    df = spark.readStream \
        .format('delta') \
        .load(input_path)

    df = df.withColumn('extracted_data', from_json('raw_json', BRONZE_SCHEMA)) \
        .select('extracted_data.*')

    query = df.writeStream \
        .foreachBatch(
            lambda df, batch_id: process_batch(df, batch_id, spark, output_path)
        ) \
        .trigger(availableNow=True) \
        .option('checkpointLocation', checkpoint_path) \
        .start()
    
    query.awaitTermination()
