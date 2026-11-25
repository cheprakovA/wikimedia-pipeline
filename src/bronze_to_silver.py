import logging

from delta import configure_spark_with_delta_pip
from delta.tables import DeltaTable
from pyspark.sql import SparkSession
from pyspark.sql.types import BooleanType, LongType, StringType, StructType, StructField
from pathlib import Path

from src.transformations import transform_bronze_to_silver
from src.manifest import load_manifest, save_manifest


BRONZE_SCHEMA = StructType([
    StructField('wiki',      StringType(),  True),
    StructField('id',        LongType(),    True),
    StructField('timestamp', LongType(),    True),
    StructField('title',     StringType(),  True),
    StructField('type',      StringType(),  True),
    StructField('bot',       BooleanType(), True),
])


def run_pipeline(spark: SparkSession, input_path: Path, 
                 output_path: Path, manifest_path: Path):
    processed_files = load_manifest(manifest_path)
    is_delta = DeltaTable.isDeltaTable(spark, str(output_path))

    if processed_files and not is_delta:
        raise RuntimeError('manifest contains processed files, ' 
                           'but Silver table is missing')

    if not input_path.exists():
        raise FileNotFoundError(f'No input files: {input_path}')

    if input_path.is_file():
        candidates = [input_path]
    else:
        candidates = list(input_path.glob('event_*.jsonl'))

    paths = [
        str(p) for p in candidates
        if p.is_file() and p.name not in processed_files
    ]
    
    if not paths:
        logging.info(f'no new files were added to {input_path}')
        return
    
    bronze_df = spark.read.schema(BRONZE_SCHEMA).json(paths)
    silver_df = transform_bronze_to_silver(bronze_df)

    if is_delta:
        delta_table = DeltaTable.forPath(spark, str(output_path))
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
            .save(str(output_path))

    save_manifest(manifest_path, 
                  processed_files.union(Path(p).name for p in paths))

def main():
    builder = (
        SparkSession.builder
            .appName('WikimediaPipeline')
            .master('local[2]')
            .config('spark.driver.memory', '1g')
            .config('spark.sql.shuffle.partitions', '2')
            .config('spark.sql.session.timeZone', 'UTC')
            .config("spark.sql.extensions",
                    "io.delta.sql.DeltaSparkSessionExtension")
            .config("spark.sql.catalog.spark_catalog",
                    "org.apache.spark.sql.delta.catalog.DeltaCatalog")
    )

    spark = configure_spark_with_delta_pip(builder).getOrCreate()

    run_pipeline(spark, Path('data/raw/events_extended.jsonl'), Path('data/silver/recent_changes'))

    spark.stop()


if __name__ == '__main__':
    main()