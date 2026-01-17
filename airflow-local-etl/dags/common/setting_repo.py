import json

from airflow.providers.postgres.hooks.postgres import PostgresHook
from sqlalchemy.engine import cursor


class SettingsRepository:

    def __init__(self, pg_hook: PostgresHook, schema: str):
        self.pg_hook = pg_hook
        self.schema = schema

    def get_setting(self, setting_key: str, default_value: any = None):
        # Получить настройку из stg.settings по ключу
        sql = f"""
            SELECT settings 
            FROM {self.schema}.settings 
            WHERE settings_key = %s;
        """

        result = self.pg_hook.get_first(sql, parameters=(setting_key,))

        if result:
            return result[0]
        else:
            return default_value

    def save_setting(self, setting_key: str, setting_value: dict, cur: cursor):
        setting_json = json.dumps(setting_value)

        sql = f"""
            INSERT INTO {self.schema}.settings (settings_key, settings)
            VALUES (%s, %s)
            ON CONFLICT (settings_key) 
            DO UPDATE SET settings = EXCLUDED.settings;
        """

        cur.execute(sql, (setting_key, setting_json))
