import argparse

from delta import DeltaTable
from pyspark.sql import SparkSession

from scripts.common import resources


def table_details(spark: SparkSession, path: str):
    return DeltaTable.forPath(spark, path).detail().select('location', 'numFiles', 'sizeInBytes')


def table_history(spark, path, limit=5):
    return (
        DeltaTable.forPath(spark, path)
        .history(limit)
        .select('version', 'timestamp', 'operation', 'operationMetrics')
    )


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('path')
    args = parser.parse_args()
    with resources() as (spark, _):
        table_details(spark, args.path).show(truncate=False)
        table_history(spark, args.path).show(truncate=False)


if __name__ == '__main__':
    main()
