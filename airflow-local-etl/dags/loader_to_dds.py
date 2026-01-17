"""Example DAG demonstrating the usage of the TaskGroup."""
import json
import logging
from datetime import datetime, timedelta
from typing import List

from airflow.models.dag import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.trigger_dagrun import TriggerDagRunOperator
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.sensors.external_task import ExternalTaskSensor
from airflow.utils import yaml
from airflow.utils.task_group import TaskGroup

from sqlalchemy.engine import cursor
from common.setting_repo import SettingsRepository

log = logging.getLogger(__name__)


def load_connections_from_yaml(file_path):
    with open(file_path, 'r') as file:
        return yaml.safe_load(file)


class StgJsonLoader:
    def __init__(self, cnfgs):
        self.dwh_hook = PostgresHook(postgres_conn_id=cnfgs["con_id"])
        self.src_name = cnfgs["src_name"]
        self.tgt_name = cnfgs["tgt_name"]
        self.src_columns = cnfgs["src_columns"]
        self.tgt_columns = cnfgs["tgt_columns"]
        self.inc_field = cnfgs["inc_field"]
        self.tfm_field = cnfgs["tfm_field"]
        self.tfm_columns = cnfgs["tfm_columns"]
        self.settings_repo = SettingsRepository(self.dwh_hook, "stg")
        self.SETTING_KEY = f'{self.src_name}_last_loaded_id'

    def clean_stg(self):
        clean_sql = f"truncate table {self.tgt_name}"
        self.dwh_hook.run(clean_sql)

    def load_to_stg(self):
        self.clean_stg()

        last_load_dttm = self._get_last_loaded_dt()

        new_records = self._extract_from_ods(last_load_dttm)

        if not new_records:
            return

        with self.dwh_hook.get_conn() as conn:
            with conn.cursor() as cur:
                try:
                    max_loaded_dt = self._save_to_staging(new_records, cur)
                    log.info(max_loaded_dt)
                    self._update_last_loaded_id(max_loaded_dt, cur)
                    conn.commit()
                    # Зафиксировать транзакцию
                except Exception as e:
                    conn.rollback()  # Откатить транзакцию в случае ошибки
                    print(f"Error occurred: {e}")
                    raise ValueError(e)

    def _extract_from_ods(self, last_loaded: datetime) -> List[list]:
        log.info(f"ldttm: {last_loaded}")
        log.info("start loading from ods..")
        columns_str = ', '.join(self.src_columns)
        sql = f"""
                    SELECT 
                        {columns_str}
                    FROM {self.src_name}
                    WHERE cast({self.inc_field} as date) > cast(%s as date)
                    ORDER BY {self.inc_field}
                """
        records = self.dwh_hook.get_records(sql, parameters=(last_loaded,))
        log.info(f"loaded {records}")

        return records

    def _extract_values(self, data: any) -> List:
        if isinstance(data, dict):
            values = []
            for key in self.tfm_columns:
                value = data.get(key)
                if value is not None:
                    if isinstance(value, (dict, list)):
                        values.extend(self._extract_values(value))
                    else:
                        values.append(value)
            return values
        elif isinstance(data, list):
            values = []
            for item in data:
                values.extend(self._extract_values(item))
            return values
        else:
            return []

    def _transform_record(self, obj_info) -> List:
        log.info(f"start parsing {obj_info}...")
        if isinstance(obj_info, dict):
            obj_info = json.dumps(obj_info)
        obj = json.loads(obj_info)
        log.info(obj)
        # Возвращаем список значений в том порядке, в котором они идут в объекте
        changed_values = []  # Извлекаем значения по ключам
        for col in self.tfm_columns:
            val = obj[col]
            if col == "createdAt":
                # val = datetime.fromtimestamp(val)
                milliseconds = 1768432232996
                seconds = milliseconds / 1000.0
                dt = datetime.fromtimestamp(seconds)
                millis = milliseconds % 1000
                # Форматируем время с миллисекундами
                val = dt.strftime('%Y-%m-%d %H:%M:%S') + f'.{millis:03d}'
            log.info(f"name: {col} value {val}")
            changed_values.append(val)

        log.info(f"object {self.tfm_field} was parsed to {changed_values}")
        return changed_values

    def _transform(self, records: List[list]) -> List[list]:
        ls_records = []
        for record in records:
            obj_info = record[1]
            transformed_values = self._transform_record(obj_info)
            transformed_values.append(record[len(record) - 2])
            transformed_values.append(record[len(record) - 1])
            log.info(f'_transform ed {transformed_values}')
            ls_records.append(transformed_values)
        return ls_records

    def _get_last_loaded_dt(self) -> datetime:
        settings = self.settings_repo.get_setting(
            self.SETTING_KEY,
            default_value={'last_loaded_id': 0}
        )

        if isinstance(settings, str):
            settings = json.loads(settings)
        return datetime.fromtimestamp(settings.get('last_loaded_id', 0))

    def _save_to_staging(self, records: List[list], cur: cursor) -> int:
        log.info("saving to stg start..")
        if not records:
            return 0

        columns_str = ', '.join(self.tgt_columns)
        placeholders = ', '.join(['%s'] * len(self.tgt_columns))

        insert_records = self._transform(records)

        for record in insert_records:
            log.info(f"diff {len(record)} {len(self.tgt_columns)}")
            ins = f'INSERT INTO {self.tgt_name} ({columns_str}) VALUES ({placeholders})'
            cur.execute(ins, record)

        max_dt = max(record[len(self.src_columns) - 1] for record in records)
        log.info(max_dt)
        return int(max_dt.timestamp())

    def _update_last_loaded_id(self, new_max_dt: int, cur: cursor):
        self.settings_repo.save_setting(
            self.SETTING_KEY,
            {'last_loaded_id': new_max_dt}, cur
        )


# '*/5 * * * *'
with DAG(
        dag_id="dds_loader",
        start_date=datetime.now() - timedelta(minutes=1),
        schedule_interval="@hourly",
        catchup=False,
        is_paused_upon_creation=False,
        tags=["loader_to_dds"]) as dag:
    configs = load_connections_from_yaml("./dags/config/dds_table_config.yaml")
    loader = StgJsonLoader

    with TaskGroup("load_to_stg", tooltip="Tasks for section_1") as section_1:
        transactions_table = configs["transactions"]
        task_1 = PythonOperator(
            task_id='transactions_load_to_stg',
            python_callable=loader(transactions_table).load_to_stg,
            provide_context=True
        )

    with TaskGroup("load_to_dds", tooltip="Tasks for section_2") as section_2:
        task1 = SQLExecuteQueryOperator(
            task_id='transactions_load_to_dds',
            conn_id='pg_dwh_db',
            sql=['//ddl/insert_into_dm_transaction.sql'],
            autocommit=False
        )

        task2 = SQLExecuteQueryOperator(
            task_id='transactions_processed_load_to_dds',
            conn_id='pg_dwh_db',
            sql=['//ddl/insert_into_dm_transaction_processed.sql'],
            params={
                "src": "kafka"
            },
            autocommit=False
        )

        task1 >> task2

    trigger_child = TriggerDagRunOperator(
        task_id="trigger_next_dag",
        trigger_dag_id="transactions_loader_clickhouse",  # Укажите реальный ID
        wait_for_completion=False,  # Не ждать завершения дочернего
        poke_interval=20
    )

    section_1 >> section_2 >> trigger_child
