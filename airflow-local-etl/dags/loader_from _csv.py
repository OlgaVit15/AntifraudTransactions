from airflow import DAG
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.operators.python import PythonOperator
from datetime import datetime, timedelta
import pandas as pd


class CsvLoader:
    def __init__(self, path: str, table: str):
        self.path = path
        self.table = table

    def load_csv_to_postgres(self):
        df = pd.read_csv(self.path, delimiter=";", decimal='.')
        print(df.size)
        pg_hook = PostgresHook(postgres_conn_id='pg_dwh_db')
        dttm = pg_hook.get_records("select max(loaded_dttm) from dds.dm_transaction where source = 'csv'")
        if dttm[0][0] is None or pd.to_datetime(df["loaded_dttm"].max(), unit='ms') > dttm[0][0]:
            columns = ["transaction_num", "created_at_dttm", "account_id", "amount", "currency", "merchant", "country",
                       "source", "loaded_dttm", "changed_dttm"]
            df["createdAt"] = pd.to_datetime(df["createdAt"], unit='ms')
            df["loaded_dttm"] = pd.to_datetime(df["loaded_dttm"], unit='ms')
            df['amount'] = df['amount'].str.replace(',', '.').astype(float)
            df["changed_dttm"] = datetime.now()
            data_to_insert = [tuple(row) for row in df.itertuples(index=False)]
            pg_hook.insert_rows(table=self.table, rows=data_to_insert, columns=columns)
            print(f"Successfully loaded {len(data_to_insert)} rows into {self.table}")


with DAG(
        dag_id='csv_to_postgres_dag',
        start_date=datetime.now() - timedelta(minutes=1),
        schedule_interval='@daily',
        catchup=False,
        is_paused_upon_creation=False,
        tags=['postgres', 'csv', 'load'],
) as dag:
    create_DDL = SQLExecuteQueryOperator(
        task_id='create_ddl_postgre',
        conn_id='pg_dwh_db',
        sql=['//ddl/DDL_create.sql'],
        autocommit=True
    )
    load_transactions = PythonOperator(
        task_id='load_csv_data',
        python_callable=CsvLoader("./dags/csv/transactions_data.csv", "dds.dm_transaction").load_csv_to_postgres
    )

    load_transactions_processed = SQLExecuteQueryOperator(
        task_id='transactions_processed_load_from_csv',
        conn_id='pg_dwh_db',
        sql='//ddl/insert_into_dm_transaction_processed.sql',
        params={
            "src": "csv"
        },
        autocommit=False
    )
    create_DDL >> load_transactions >> load_transactions_processed
