from datetime import datetime

from airflow.sdk import dag, task


@task()
def print_console_message_first():
    print('First hello from Airflow')


@task()
def print_console_message_second():
    print('Second hello from Airflow')


@dag(
    dag_id='smoke_test',
    start_date=datetime(2021, 1, 1), 
    schedule=None,
    catchup=False
)
def generate_dag():
    print_console_message_first() >> print_console_message_second()


generate_dag()