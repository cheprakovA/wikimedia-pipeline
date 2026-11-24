from delta import configure_spark_with_delta_pip
from delta.tables import DeltaTable
from pyspark.sql import SparkSession
from pathlib import Path

from src.transformations import transform_bronze_to_silver


def run_pipeline(spark: SparkSession, input_path: Path, output_path: Path):
    if input_path.is_file():
        paths = [str(input_path)]
    else:
        paths = [str(p) for p in input_path.glob('event_*.jsonl')]

    if not paths:
        raise FileNotFoundError(f'No input files: {input_path}')
    
    bronze_df = spark.read.json(paths)
    silver_df = transform_bronze_to_silver(bronze_df)

    if DeltaTable.isDeltaTable(spark, str(output_path)):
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