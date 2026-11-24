from delta import configure_spark_with_delta_pip
from pyspark.sql import SparkSession
from pathlib import Path

from src.transformations import transform_bronze_to_silver


RAW_EVENTS_PATH = Path('tests/fixtures/events.jsonl')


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

    try:
        bronze_df = spark.read.json(str(RAW_EVENTS_PATH))
        silver_df = transform_bronze_to_silver(bronze_df)
    except:
        spark.stop()

    silver_df.write \
        .format('delta') \
        .mode('overwrite') \
        .save('data/silver/recent_changes')

    restored_df = spark.read.format('delta').load('data/silver/recent_changes')

    restored_df.show()


if __name__ == '__main__':
    main()