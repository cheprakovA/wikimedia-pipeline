import logging

from delta import configure_spark_with_delta_pip
from delta.tables import DeltaTable
from pyspark.sql import SparkSession
from pyspark.sql.types import BooleanType, LongType, StringType, StructType, StructField
from pathlib import Path

from src.transformations import transform_bronze_to_silver
from src.manifest import load_manifest, save_manifest
from src.s3_storage import S3Storage


BRONZE_SCHEMA = StructType([
    StructField('wiki',      StringType(),  True),
    StructField('id',        LongType(),    True),
    StructField('timestamp', LongType(),    True),
    StructField('title',     StringType(),  True),
    StructField('type',      StringType(),  True),
    StructField('bot',       BooleanType(), True),
])


def run_pipeline(storage: S3Storage, 
                 spark: SparkSession, 
                 input_path: str, 
                 output_path: str, 
                 checkpoint_key: str) -> None:
    processed_files = load_manifest(storage, checkpoint_key)
    is_delta = DeltaTable.isDeltaTable(spark, output_path)

    if processed_files and not is_delta:
        raise RuntimeError('manifest contains processed files, ' 
                           'but Silver table is missing')

    new_keys = [key for key, _ in storage.list_objects(input_path)
                if key.endswith('.jsonl') and key not in processed_files]

    paths = [f's3a://{storage.bucket}/{key}' for key in new_keys]
    
    if not paths:
        logging.info(f'no new files were added to {input_path}')
        return
    
    bronze_df = spark.read.schema(BRONZE_SCHEMA).json(paths)
    silver_df = transform_bronze_to_silver(bronze_df)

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

    save_manifest(storage, checkpoint_key, processed_files.union(new_keys))
