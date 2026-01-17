import os
from airflow import settings
from airflow.models import Connection
from airflow.utils import yaml
from sqlalchemy.orm import sessionmaker


def load_connections_from_yaml(file_path):
    with open(file_path, 'r') as file:
        return yaml.safe_load(file)


config = load_connections_from_yaml('./dags/config/config.yaml')


def create_connections(config):
    session = settings.Session()

    for conn in config['connections']:
        connection = Connection(
            conn_id=conn['conn_id'],
            conn_type=conn['conn_type'],
            host=conn['host'],
            schema=conn.get('schema'),
            login=conn.get('login'),
            password=conn.get('password'),
            port=conn.get('port')
        )

        # Проверка, существует ли подключение, если нет, добавляем его
        existing_conn = session.query(Connection).filter_by(conn_id=conn['conn_id']).first()
        if not existing_conn:
            session.add(connection)

    # Сохранение изменений и закрытие сессии
    session.commit()
    session.close()


if __name__ == "__main__":
    create_connections(config)
