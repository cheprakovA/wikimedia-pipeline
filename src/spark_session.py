from delta import configure_spark_with_delta_pip
from pyspark.sql import SparkSession

from src.config import (
    SPARK_MASTER,
    SPARK_DRIVER_MEMORY,
    SPARK_SHUFFLE_PARTITIONS,
    SPARK_EVENT_LOG_DIR,
    DELTA_SNAPSHOT_PARTITIONS,
    S3_ENDPOINT
)

def create_spark_session(
    app_name: str,
    extra_packages: list[str] | None = None
) -> SparkSession:
    '''
    Create a SparkSession with the necessary configurations for Delta Lake and S3 access.
    '''

    builder = (
        SparkSession.builder
            .appName(app_name)
            .master(SPARK_MASTER)
            .config('spark.driver.memory', SPARK_DRIVER_MEMORY)
            .config('spark.sql.shuffle.partitions', SPARK_SHUFFLE_PARTITIONS)
            .config('spark.sql.session.timeZone', 'UTC')
            .config('spark.sql.extensions',
                    'io.delta.sql.DeltaSparkSessionExtension')
            .config('spark.sql.catalog.spark_catalog',
                    'org.apache.spark.sql.delta.catalog.DeltaCatalog')
            .config('spark.eventLog.enabled', 'true')
            .config('spark.eventLog.dir', SPARK_EVENT_LOG_DIR)
            .config('spark.eventLog.compress', 'true')
            .config('spark.databricks.delta.snapshotPartitions', 
                    str(DELTA_SNAPSHOT_PARTITIONS))
            .config('spark.hadoop.fs.s3a.endpoint', S3_ENDPOINT)
            .config('spark.hadoop.fs.s3a.endpoint.region', 'us-east-1')
            .config('spark.hadoop.fs.s3a.path.style.access', 'true')
            .config('spark.hadoop.fs.s3a.connection.ssl.enabled', 'false')
            .config(
                'spark.hadoop.fs.s3a.aws.credentials.provider',
                'software.amazon.awssdk.auth.credentials.EnvironmentVariableCredentialsProvider'
            )
            .config(
                'spark.sql.sources.parallelPartitionDiscovery.parallelism', 
                str(SPARK_SHUFFLE_PARTITIONS)
            )
            .config('spark.databricks.delta.vacuum.parallelDelete.enabled', 'true')
            .config(
                'spark.databricks.delta.vacuum.parallelDelete.parallelism', 
                str(SPARK_SHUFFLE_PARTITIONS)
            )
    )

    packages = [
        'org.apache.hadoop:hadoop-aws:3.4.2',
        *(extra_packages or [])
    ]

    spark = configure_spark_with_delta_pip(
        builder, 
        extra_packages=packages
    ).getOrCreate()
    
    jvm = spark.sparkContext._jvm

    jvm.org.apache.logging.log4j.core.config.Configurator.setLevel(
        'org.apache.spark.sql.execution.streaming.ChecksumCheckpointFileManager',
        jvm.org.apache.logging.log4j.Level.ERROR
    )

    return spark