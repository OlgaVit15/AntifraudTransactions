import datetime
import json
import logging
from typing import List

from airflow.providers.postgres.hooks.postgres import PostgresHook
from sqlalchemy.engine import cursor

from common.kafka_consumer import process_kafka_messsages
from common.setting_repo import SettingsRepository

log = logging.getLogger(__name__)


class KafkaLoader:
    def __init__(self, topic: str, kafka_srvrs: str, poll_timeout: int, count: int, dwh_hook: PostgresHook,
                 tgt_name: str, columns: list):
        self.topic = topic
        self.kafka_srvrs = kafka_srvrs
        self.settings_repo = SettingsRepository(dwh_hook, "ods")
        # Ключ для хранения позиции курсора в stg.settings
        self.SETTING_KEY = f'{topic}_last_loaded_id'
        self.poll_timeout = poll_timeout
        self.count = count
        self.dwh_hook = dwh_hook
        self.tgt_name = tgt_name
        self.columns = columns

    def load_messages_to_pg(self):

        last_loaded_dttm = self._get_last_loaded_id()
        log.info(f"last_loaded_dttm = {last_loaded_dttm}")
        end_loaded_dttm = datetime.datetime.now().replace(minute=0, second=0, microsecond=0).timestamp()
        log.info(f"временной предел {datetime.datetime.fromtimestamp(end_loaded_dttm)}")
        loaded_messages = self._read_messages_from_kafka(last_loaded_dttm, end_loaded_dttm)

        if loaded_messages is not None:
            with (self.dwh_hook.get_conn() as conn):
                with conn.cursor() as cur:
                    try:
                        max_loaded_dttm = self._save_to_staging(loaded_messages, cur)
                        self._update_last_loaded_id(max_loaded_dttm, cur)
                        conn.commit()
                        # Зафиксировать транзакцию
                    except Exception as e:
                        conn.rollback()  # Откатить транзакцию в случае ошибки
                        print(f"Error occurred: {e}")
                        raise ValueError(e)

    def _read_messages_from_kafka(self, last_loaded_dttm, end_timestamp_ms):
        kafka_srvrs = self.kafka_srvrs
        topic = self.topic
        poll_timeout = self.poll_timeout
        last_loaded_dttm = last_loaded_dttm

        loaded_messages = process_kafka_messsages(kafka_srvrs, topic, poll_timeout, last_loaded_dttm, end_timestamp_ms)

        return loaded_messages

    def _get_last_loaded_id(self) -> int:
        settings = self.settings_repo.get_setting(
            self.SETTING_KEY,
            default_value={'last_loaded_id': 0}
        )

        if isinstance(settings, str):
            settings = json.loads(settings)
        return settings.get('last_loaded_id', 0)

    def _save_to_staging(self, records: List[dict], cur: cursor):
        # Сохранить записи и вернуть максимальный id
        if not records:
            return 0

        columns_str = ', '.join(self.columns)
        placeholders = ', '.join(['%s'] * len(self.columns))
        for record in records:
            obj_id = str(record["key"])
            upd = record["timestamp_dt"]
            json_string = json.dumps(record["value"], ensure_ascii=False)
            log.info(json_string)
            ins = f'INSERT INTO {self.tgt_name} ({columns_str}) VALUES ({placeholders})'
            cur.execute(ins, (obj_id, json_string, upd))

        max_id = max(record["timestamp_ms"] for record in records)
        log.info(f"max_id = {int(max_id)}")
        return max_id

    def _update_last_loaded_id(self, new_max_id: int, cur: cursor):
        # Обновить курсор
        self.settings_repo.save_setting(
            self.SETTING_KEY,
            {'last_loaded_id': new_max_id}, cur
        )