import logging
from airflow import DAG
from datetime import datetime, timedelta

from airflow.utils import yaml
from airflow_clickhouse_plugin.operators.clickhouse import ClickHouseOperator

from common.load_from_kafka import KafkaLoader

log = logging.getLogger(__name__)

# Define default arguments for the DAG
default_args = {
    'owner': 'airflow',
    'start_date': datetime.now() - timedelta(minutes=1),
    'retries': 1,
}

# Define the DAG
with DAG(
        dag_id='transactions_loader_clickhouse',
        default_args=default_args,
        schedule_interval="@hourly",
        is_paused_upon_creation=False,
        # '*/5 * * * *',  # Set to None for manual runs in modern Airflow
        tags=['transactions', 'ch', 'hourly'],
) as dag:

    # create_task = ClickHouseOperator(
    #     task_id='create_data',
    #     sql="./dags/ddl/ch_dd_init.sql",
    #     clickhouse_conn_id='ch_conn'
    # )

    insert_data_task = ClickHouseOperator(
        task_id='insert_data',
        sql="with max_dt as (select max(loaded_dttm) as max_dt from dm_transaction_offline) "
            "INSERT INTO dm_transaction_offline "
            "SELECT "
            "transaction_num, created_at_dttm,"
            "account_id,"
            "amount,"
            "currency,"
            "merchant,"
            "country,"
            "source,"
            "loaded_dttm,"
            "result,"
            "replaceRegexpAll(rules_triggered, '[\[\]\"]', '') as rules_triggered,"
            "now() as changed_dttm "
            "FROM postgresql('pg-gateway:5432', 'transactions_dwh', 'dm_transaction_processed', 'suser', 'example', "
            "'dds')"
            "where loaded_dttm > (select coalesce(max_dt, date'1900-01-01') from max_dt);",
        clickhouse_conn_id='ch_conn'
    )

    insert_data_task
