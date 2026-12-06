from os import getenv
from datetime import datetime, timedelta

from airflow.sdk import dag
from airflow.providers.docker.operators.docker import DockerOperator
from airflow.providers.standard.operators.bash import BashOperator
from airflow.providers.standard.operators.python import PythonOperator
from airflow.exceptions import AirflowException

from docker.types import Mount


def fail_dag():
    raise AirflowException('pipeline task failed')


GENERAL_CONFIGURATION = {
    'image': 'wikimedia-pipeline:0.1',
    'docker_url': 'unix://var/run/docker.sock',
    'mount_tmp_dir': False,
    'auto_remove': 'success',
    'network_mode': 'wikimedia-pipeline_default',
    'environment': {
        'S3_ENDPOINT': 'http://seaweedfs:8333',
        'KAFKA_BOOTSTRAP_SERVERS': 'kafka:29092',
        'SPARK_MASTER': 'local[4]',
        'SPARK_DRIVER_MEMORY': '4g',
        'SPARK_SHUFFLE_PARTITIONS': '2',
        'SPARK_EVENT_LOG_DIR': 'file:///app/data/spark-events',
        'SPARK_LOCAL_IP': '127.0.0.1',
        'MAX_EVENTS': '10000'
    },
    'private_environment': {
        'AWS_ACCESS_KEY_ID': getenv('AWS_ACCESS_KEY_ID', ''),
        'AWS_SECRET_ACCESS_KEY': getenv('AWS_SECRET_ACCESS_KEY', ''),
    },
    'mounts': [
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
    'mem_limit': '6g',
}


@dag(
    dag_id='wikimedia_pipeline',
    start_date=datetime(2026, 12, 1),
    schedule='*/30 * * * *',
    default_args={
        'retries': 2,
        'retry_delay': timedelta(minutes=1)
    },
    max_active_runs=1,
    catchup=False
)
def run_pipeline():
    ssh_command = (
        'ssh -i /opt/airflow/ssh/monitor_ed25519 '
        '-o UserKnownHostsFile=/opt/airflow/ssh/known_hosts '
        '-o StrictHostKeyChecking=yes '
        '-o BatchMode=yes '
        '-o ConnectTimeout=5 '
        'airflow-monitor@host.docker.internal'
    )

    run_key = '{{ macros.uuid.uuid5(macros.uuid.NAMESPACE_URL, run_id).hex }}'

    start_monitoring = BashOperator(
        task_id='start_monitoring',
        bash_command=f'{ssh_command} start {run_key}',
        retries=0,
    )

    collect = DockerOperator(
        task_id='collect',
        command=['python', '-m', 'src.stages.collect_stage'],
        do_xcom_push=False,
        **GENERAL_CONFIGURATION
    )

    bronze = DockerOperator(
        task_id='bronze',
        command=['python', '-m', 'src.stages.bronze_stage'],
        do_xcom_push=False,
        **GENERAL_CONFIGURATION
    )
    
    silver = DockerOperator(
        task_id='silver',
        command=['python', '-m', 'src.stages.silver_stage'],
        retrieve_output=True,
        retrieve_output_path='/tmp/task_result.pkl',
        do_xcom_push=True,
        **GENERAL_CONFIGURATION
    )

    gold = DockerOperator(
        task_id='gold',
        command=['python', '-m', 'src.stages.gold_stage'],
        retrieve_output=True,
        retrieve_output_path='/tmp/task_result.pkl',
        do_xcom_push=True,
        **GENERAL_CONFIGURATION
    )

    retention = DockerOperator(
        task_id='retention',
        command=[
            'python',
            '-m',
            'src.stages.retention_stage',
            "{{ ti.xcom_pull(task_ids='silver') | tojson }}",
            "{{ ti.xcom_pull(task_ids='gold') | tojson }}"
        ],
        do_xcom_push=False,
        **GENERAL_CONFIGURATION
    )

    vacuum = DockerOperator(
        task_id='vacuum',
        command=['python', '-m', 'src.maintenance'],
        do_xcom_push=False,
        **GENERAL_CONFIGURATION
    )

    stop_monitoring = BashOperator(
        task_id='stop_monitoring',
        bash_command=f'{ssh_command} stop {run_key}',
        trigger_rule='all_done',
    )

    watcher = PythonOperator(
        task_id='watcher',
        python_callable=fail_dag,
        trigger_rule='one_failed',
        retries=0,
    )

    start_monitoring >> collect >> bronze >> silver >> gold >> retention >> vacuum >> stop_monitoring

    [
        start_monitoring,
        collect,
        bronze,
        silver,
        gold,
        retention,
        vacuum,
        stop_monitoring,
    ] >> watcher

run_pipeline()
