from os import getenv
from datetime import datetime

from airflow.sdk import dag
from airflow.providers.docker.operators.docker import DockerOperator

from docker.types import Mount


@dag(
    dag_id='docker_smoke_test',
    start_date=datetime(2021, 1, 1), 
    schedule=None,
    catchup=False
)
def airflow_docker_operator():
    docker_operator_task = DockerOperator(
        task_id='check_pipeline_container',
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
            'BENCHMARK_MODE': 'true'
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

airflow_docker_operator()


