from datetime import UTC, datetime, timedelta
from os import getenv

from airflow.providers.docker.operators.docker import DockerOperator
from airflow.sdk import dag
from docker.types import Mount


@dag(
    dag_id='wikimedia_retention',
    start_date=datetime(2026, 12, 1, tzinfo=UTC),
    schedule='20 */6 * * *',
    default_args={'retries': 1, 'retry_delay': timedelta(minutes=1)},
    max_active_runs=1,
    catchup=False,
)
def run_retention():
    DockerOperator(
        pool='wikimedia_spark',
        image='wikimedia-pipeline:0.1',
        task_id='retention',
        command=['python', '-m', 'src.stages.retention_stage'],
        do_xcom_push=False,
        docker_url='unix://var/run/docker.sock',
        mount_tmp_dir=False,
        auto_remove='success',
        network_mode='wikimedia-pipeline_default',
        environment={
            'TZ': 'UTC',
            'S3_ENDPOINT': 'http://seaweedfs:8333',
            'SPARK_MASTER': 'local[4]',
            'SPARK_DRIVER_MEMORY': '4g',
            'SPARK_SHUFFLE_PARTITIONS': '8',
            'SPARK_EVENT_LOG_DIR': 'file:///app/data/spark-events',
            'SPARK_LOCAL_IP': '127.0.0.1',
        },
        private_environment={
            'AWS_ACCESS_KEY_ID': getenv('AWS_ACCESS_KEY_ID', ''),
            'AWS_SECRET_ACCESS_KEY': getenv('AWS_SECRET_ACCESS_KEY', ''),
        },
        mounts=[
            Mount(
                source='wikimedia-pipeline_ivy-cache',
                target='/root/.ivy2.5.2',
                type='volume',
            ),
            Mount(
                source='/home/dataeng/projects/wikimedia-pipeline/data',
                target='/app/data',
                type='bind',
            ),
        ],
        mem_limit='6g',
    )


run_retention()
