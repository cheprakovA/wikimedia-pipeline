from os import getenv
from datetime import datetime, timedelta

from airflow.sdk import dag
from airflow.providers.docker.operators.docker import DockerOperator


@dag(
    dag_id='wikimedia_kafka_monitoring',
    start_date=datetime(2026, 12, 1),
    schedule='*/5 * * * *',
    default_args={
        'retries': 1,
        'retry_delay': timedelta(minutes=1)
    },
    max_active_runs=1,
    catchup=False
)
def run_monitoring():
    monitoring = DockerOperator(
        image='wikimedia-pipeline:0.1',
        task_id='monitoring',
        command=['python', '-m', 'src.kafka_monitoring'],
        do_xcom_push=False,
        docker_url='unix://var/run/docker.sock',
        mount_tmp_dir=False,
        auto_remove='success',
        network_mode='wikimedia-pipeline_default',
        environment={
            'S3_ENDPOINT': 'http://seaweedfs:8333',
            'KAFKA_BOOTSTRAP_SERVERS': 'kafka:29092',
        },
        private_environment={
            'AWS_ACCESS_KEY_ID': getenv('AWS_ACCESS_KEY_ID', ''),
            'AWS_SECRET_ACCESS_KEY': getenv('AWS_SECRET_ACCESS_KEY', ''),
        },
        mem_limit='256m',
        execution_timeout=timedelta(minutes=2),
    )


run_monitoring()
