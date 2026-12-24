from contextlib import contextmanager

from src.config import S3_BUCKET
from src.s3_storage import S3Storage, create_s3_client
from src.spark_session import create_spark_session


@contextmanager
def resources():
    spark = create_spark_session('WikimediaChecks')
    try:
        client = create_s3_client()
        try:
            yield spark, S3Storage(client, S3_BUCKET)
        finally:
            client.close()
    finally:
        spark.stop()


def read_delta(spark, path, version=None):
    reader = spark.read.format('delta')
    if version is not None:
        reader = reader.option('versionAsOf', version)
    return reader.load(path)


def assert_same_rows(actual, expected):
    assert set(actual.columns) == set(expected.columns), 'column mismatch'
    expected = expected.select(*actual.columns)
    assert actual.schema.simpleString() == expected.schema.simpleString(), 'schema mismatch'
    assert actual.exceptAll(expected).isEmpty(), 'unexpected rows'
    assert expected.exceptAll(actual).isEmpty(), 'missing rows'


def require(condition, message):
    if not condition:
        raise AssertionError(message)
