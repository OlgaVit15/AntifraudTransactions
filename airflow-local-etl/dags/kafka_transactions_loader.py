import logging

from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime, timedelta

from airflow.operators.trigger_dagrun import TriggerDagRunOperator
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.sensors.external_task import ExternalTaskSensor
from airflow.utils import yaml

from common.load_from_kafka import KafkaLoader

log = logging.getLogger(__name__)


def load_connections_from_yaml(file_path):
    with open(file_path, 'r') as file:
        return yaml.safe_load(file)


# Define the Python callable function
def load_from_kafka_transactions():
    config = load_connections_from_yaml("./dags/config/kafka_api_config.yaml")
    cnfgs = config["transactions"]
    log.info(cnfgs["kafka_srvrs"])
    kafka_srvrs = cnfgs["kafka_srvrs"]
    topic = cnfgs["topic"]
    poll_timeout = cnfgs["poll_timeout"]
    count = cnfgs["count"]
    con_id = cnfgs["tgt_hook"]
    dwh_hook = PostgresHook(postgres_conn_id=con_id)
    tgt_name = cnfgs["tgt_name"]
    columns = cnfgs["columns"]

    loader = KafkaLoader(topic, kafka_srvrs, poll_timeout, count, dwh_hook, tgt_name, columns)

    loader.load_messages_to_pg()


def load_from_kafka_processed_transactions():
    config = load_connections_from_yaml("./dags/config/kafka_api_config.yaml")
    cnfgs = config["processed_transactions"]
    log.info(cnfgs["kafka_srvrs"])
    kafka_srvrs = cnfgs["kafka_srvrs"]
    topic = cnfgs["topic"]
    poll_timeout = cnfgs["poll_timeout"]
    count = cnfgs["count"]
    con_id = cnfgs["tgt_hook"]
    dwh_hook = PostgresHook(postgres_conn_id=con_id)
    tgt_name = cnfgs["tgt_name"]
    columns = cnfgs["columns"]

    loader = KafkaLoader(topic, kafka_srvrs, poll_timeout, count, dwh_hook, tgt_name, columns)

    loader.load_messages_to_pg()


# Define default arguments for the DAG
default_args = {
    'owner': 'airflow',
    'start_date': datetime.now() - timedelta(minutes=1),
    'retries': 1,
}

# Define the DAG
with DAG(
        dag_id='transactions_kafka_loader',
        default_args=default_args,
        schedule_interval="@hourly",
        is_paused_upon_creation=False,
        # '*/2 * * * *',  # Set to None for manual runs in modern Airflow
        tags=['transactions', 'kafka', 'hourly'],
) as dag:

    # Define the task using PythonOperator
    load_transactions = PythonOperator(
        task_id='transactions_load_from_kafka',
        python_callable=load_from_kafka_transactions
    )

    trigger_child = TriggerDagRunOperator(
        task_id="trigger_next_dag",
        trigger_dag_id="dds_loader",  # Укажите реальный ID
        wait_for_completion=False,  # Не ждать завершения дочернего
        poke_interval=20
    )

    load_transactions >> trigger_child
