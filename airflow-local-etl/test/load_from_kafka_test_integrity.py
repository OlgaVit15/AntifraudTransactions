from unittest.mock import patch, MagicMock
import sys
import os

# Добавляем путь к dags, чтобы импорты типа common.load_from_kafka работали
sys.path.append(os.path.join(os.path.dirname(__file__), '../airflow-local-etl/dags'))


@patch('airflow.providers.postgres.hooks.postgres.PostgresHook')
@patch('common.load_from_kafka.KafkaLoader')
@patch('builtins.open')
@patch('airflow.utils.yaml.safe_load')
def test_load_from_kafka_transactions_logic(mock_yaml, mock_open, mock_loader_class, mock_pg_hook):
    from dags.transactions_kafka_loader import load_from_kafka_transactions

    # 1. Готовим фейковый конфиг YAML
    mock_yaml.return_value = {
        "transactions": {
            "kafka_srvrs": "localhost:9092",
            "topic": "test_topic",
            "poll_timeout": 1.0,
            "count": 100,
            "tgt_hook": "test_conn",
            "tgt_name": "test_table",
            "columns": ["id", "amount"]
        }
    }

    # 2. Вызываем тестируемую функцию
    load_from_kafka_transactions()

    # 3. Проверяем, что PostgresHook был создан с правильным conn_id
    mock_pg_hook.assert_called_once_with(postgres_conn_id="test_conn")

    # 4. Проверяем, что KafkaLoader был инициализирован с нашими параметрами
    mock_loader_class.assert_called_once()
    args, kwargs = mock_loader_class.call_args
    assert args[0] == "test_topic"
    assert args[1] == "localhost:9092"

    # 5. Проверяем, что метод загрузки был вызван
    mock_loader_instance = mock_loader_class.return_value
    mock_loader_instance.load_messages_to_pg.assert_called_once()
