import argparse
import time

from pyspark.sql import DataFrame, SparkSession

from scripts.check_delta_cdf import read_cdf
from scripts.common import read_delta, resources
from src.config import SILVER_STREAMING_DATA_S3_PATH
from src.transformations import page_edit_counts_cdf


def benchmark_shuffle(
    spark: SparkSession,
    cdf: DataFrame,
    snapshot: DataFrame,
    partitions=(2, 4, 8),
):
    key = 'spark.sql.shuffle.partitions'
    previous = spark.conf.get(key)
    try:
        for count in partitions:
            spark.conf.set(key, count)
            start = time.perf_counter()
            result = page_edit_counts_cdf(cdf, snapshot).agg({'edit_count': 'sum'}).first()[0]
            print(f'partitions={count}, edits={result}, seconds={time.perf_counter() - start:.2f}')
    finally:
        spark.conf.set(key, previous)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('start', type=int)
    parser.add_argument('end', type=int)
    args = parser.parse_args()

    with resources() as (spark, _):
        benchmark_shuffle(
            spark,
            read_cdf(spark, SILVER_STREAMING_DATA_S3_PATH, args.start, args.end),
            read_delta(spark, SILVER_STREAMING_DATA_S3_PATH, args.end),
        )


if __name__ == '__main__':
    main()
