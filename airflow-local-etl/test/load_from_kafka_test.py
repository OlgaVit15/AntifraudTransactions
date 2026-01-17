import pytest
from airflow.models import DagBag


@pytest.fixture
def dag_bag():
    # Указываем путь к папке с вашими дагами
    return DagBag(dag_folder='airflow-local-etl/dags', include_examples=False)


def test_dag_loading(dag_bag):
    """Проверка, что DAG загружается без ошибок"""
    dag = dag_bag.get_dag(dag_id='transactions_kafka_loader')
    assert dag_bag.import_errors == {}
    assert dag is not None
    assert len(dag.tasks) == 2


def test_dag_structure(dag_bag):
    """Проверка зависимостей в DAG"""
    dag = dag_bag.get_dag(dag_id='transactions_kafka_loader')

    load_task = dag.get_task('transactions_load_from_kafka')
    trigger_task = dag.get_task('trigger_next_dag')

    # Проверка: load_transactions >> trigger_child
    assert trigger_task in load_task.downstream_list
    assert load_task in trigger_task.upstream_list


def test_dag_params(dag_bag):
    """Проверка параметров DAG"""
    dag = dag_bag.get_dag(dag_id='transactions_kafka_loader')
    assert dag.schedule_interval == "@hourly"
    assert dag.tags == ['transactions', 'kafka', 'hourly']
