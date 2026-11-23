from pyspark.sql import SparkSession
from pathlib import Path

from src.transformations import transform_bronze_to_silver


RAW_EVENTS_PATH = Path('tests/fixtures/events.jsonl')


def main():
    spark = (
        SparkSession.builder
            .appName('WikimediaPipeline')
            .master('local[2]')
            .config('spark.driver.memory', '1g')
            .config('spark.sql.shuffle.partitions', '2')
            .config('spark.sql.session.timeZone', 'UTC')
            .getOrCreate()
    )

    try:
        bronze_df = spark.read.json(str(RAW_EVENTS_PATH))
        silver_df = transform_bronze_to_silver(bronze_df)
    except:
        spark.stop()


if __name__ == '__main__':
    main()