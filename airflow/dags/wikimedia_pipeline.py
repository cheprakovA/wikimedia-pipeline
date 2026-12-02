from os import getenv
from datetime import datetime

from airflow.sdk import dag
from airflow.providers.docker.operators.docker import DockerOperator

from docker.types import Mount


@dag(
    dag_id='wikimedia_pipeline',
    start_date=datetime(2021, 1, 1), 
    max_active_runs=1,
    schedule=None,
    catchup=False
)
def run_pipeline():
    pipeline_task = DockerOperator(
        task_id='run_pipeline',
        image='wikimedia-pipeline:0.1',
        command=['python', '-m', 'src.streaming_pipeline'],
        docker_url='unix://var/run/docker.sock',
        mount_tmp_dir=False,
        auto_remove='success',
        network_mode='wikimedia-pipeline_default',
        environment={
            'S3_ENDPOINT': 'http://seaweedfs:8333',
            'KAFKA_BOOTSTRAP_SERVERS': 'kafka:29092',
            'SPARK_MASTER': 'local[4]',
            'SPARK_DRIVER_MEMORY': '4g',
            'SPARK_SHUFFLE_PARTITIONS': '2',
            'SPARK_EVENT_LOG_DIR': 'file:///app/data/spark-events',
            'SPARK_LOCAL_IP': '127.0.0.1',
            'BENCHMARK_MODE': 'false',
            'MAX_EVENTS': '100'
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
        do_xcom_push=False,
    )

run_pipeline()


