import logging
from airflow import DAG, settings
from datetime import datetime, timedelta

from airflow.models import Connection
from airflow.operators.trigger_dagrun import TriggerDagRunOperator
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
from airflow.utils import yaml
from airflow.utils.task_group import TaskGroup
from airflow_clickhouse_plugin.operators.clickhouse import ClickHouseOperator

from common.load_from_kafka import KafkaLoader

log = logging.getLogger(__name__)

# Define default arguments for the DAG
default_args = {
    'owner': 'airflow',
    'start_date': datetime.now() - timedelta(days=2),
        # datetime.now(),
    'retries': 1,
}


with (DAG(
        dag_id='ddl_definer',
        default_args=default_args,
        schedule_interval='@daily',
        is_paused_upon_creation=False,
        # "@daily",
        # '*/5 * * * *',
        tags=['ddl', 'define', 'daily'],
) as dag):
    with TaskGroup("ddl_postgre", tooltip="Tasks for section_2") as section_1:
        create_DDL = SQLExecuteQueryOperator(
            task_id='create_ddl_postgre',
            conn_id='pg_dwh_db',
            sql=['//ddl/DDL_create.sql'],
            autocommit=True
        )
        create_DDL

    with TaskGroup("ddl_ch", tooltip="Tasks for section_2") as section_2:
        create_offline = ClickHouseOperator(
            task_id='create_offline',
            sql="CREATE TABLE if not exists dm_transaction_offline on cluster my_cluster ("
                "transaction_num String,"
                "created_at_dttm DateTime64(3),"
                "account_id Int32,"
                "amount Decimal(15, 5) DEFAULT 0,"
                "currency String,"
                "merchant String,"
                "country String,"
                "source String,"
                "loaded_dttm DateTime64(3),"
                "result String,"
                "rules_triggered String,"
                "changed_dttm DateTime64"
                ") ENGINE = ReplicatedMergeTree('/clickhouse/tables/{shard}/{database}/dm_transaction_offline_local', '{replica}')"
                "ORDER BY (transaction_num, source, loaded_dttm );",
            clickhouse_conn_id='ch_conn'
        )

        create_online = ClickHouseOperator(
            task_id='create_online_main',
            sql="CREATE TABLE if not exists dm_transaction_online ON CLUSTER 'my_cluster'"
                "("
                "transaction_id String,"
                "created_at DateTime64(3),"
                "account_id UInt64,"
                "amount Decimal(18, 2),"
                "currency String,"
                "merchant String,"
                "country String,"
                "result String,"
                "rules_triggered String,"
                "source String,"
                "kafka_loaded_dttm DateTime64,"
                "changed_dttm DateTime64 default now()"
                ")"
                "ENGINE = ReplicatedMergeTree('/clickhouse/tables/{shard}/dm_transaction_online_local', '{replica}')"
                "PARTITION BY toYYYYMM(created_at)"
                "ORDER BY (account_id, created_at, transaction_id, source);",
            clickhouse_conn_id='ch_conn'
        )

        create_kafka = ClickHouseOperator(
            task_id='create_kafka_main',
            sql="CREATE TABLE if not exists dm_transaction_kafka ON CLUSTER 'my_cluster' "
                "("
                "    transactionId String,"
                "    accountId UInt64,"
                "    amount Decimal(18, 2),"
                "    currency String,"
                "    country String,"
                "    merchant String,"
                "    createdAt DateTime64(3),"
                "    source String,"
                "    result String,"
                "    rulesTriggered String"
                ") "
                "ENGINE = Kafka "
                "SETTINGS "
                "   kafka_broker_list = 'kafka:9092', "
                "   kafka_topic_list = 'transaction-response-topic', "
                "   kafka_group_name = 'clickhouse_consumer', "
                "   kafka_format = 'JSONEachRow', "
                "   kafka_num_consumers = 1, "
                "   kafka_max_block_size = 65536;",
            clickhouse_conn_id='ch_conn'
        )

        create_mv_kafka = ClickHouseOperator(
            task_id='create_mv_kafka_main',
            sql="CREATE MATERIALIZED VIEW IF NOT EXISTS mv_dm_transaction_online ON CLUSTER 'my_cluster' "
                "TO dm_transaction_online "
                "AS "
                "SELECT "
                "    transactionId as transaction_id,"
                "    accountId as account_id,"
                "    amount,"
                "    currency,"
                "    country,"
                "    merchant ,"
                "    createdAt as created_at,"
                "    result,"
                "    rulesTriggered as rules_triggered,"
                "    source,"
                "    toDateTime64(_timestamp, 3) as kafka_loaded_dttm "
                "FROM dm_transaction_kafka;",
            clickhouse_conn_id='ch_conn'
        )

        create_client = ClickHouseOperator(
            task_id='create_client_agg',
            sql="CREATE TABLE IF NOT EXISTS dm_client_profiles_agg ON CLUSTER 'my_cluster' ("
                "    account_id UInt64,"
                "    total_amount_sum Decimal(18, 2),"
                "    tx_count UInt64,"
                "    last_tx_date DateTime64(3)"
                ")"
                "ENGINE = ReplicatedReplacingMergeTree('/clickhouse/tables/{shard}/dm_client_profiles_agg', '{replica}')"
                "ORDER BY account_id;",
            clickhouse_conn_id='ch_conn'
        )

        create_client_mv = ClickHouseOperator(
            task_id='create_client_mv',
            sql=
            "CREATE MATERIALIZED VIEW IF NOT EXISTS mv_profiles ON CLUSTER 'my_cluster' TO dm_client_profiles_agg AS"
            " select account_id, sumMerge(amount) as total_amount_sum, countMerge(count) as tx_count, maxMerge(dt) as last_tx_date from ("
            " SELECT toUInt64(account_id) as account_id, sumState(toDecimal64(amount,3)) as amount, countState() as count, maxState(toDateTime64(created_at,3)) as dt"
            " FROM dm_transaction_online GROUP BY account_id"
            " union all"
            " sELECT toUInt64(account_id) as account_id, sumState(toDecimal64(amount,3)) as amount, countState() as count, maxState(toDateTime64(created_at_dttm, 3)) as dt"
            " FROM dm_transaction_offline GROUP BY account_id"
            " ) GROUP BY account_id;",
            clickhouse_conn_id='ch_conn'
        )

        create_fraud = ClickHouseOperator(
            task_id='create_fraud',
            sql=
            " CREATE TABLE IF NOT EXISTS dm_daily_fraud_stats ON CLUSTER 'my_cluster' ("
            "     event_date Date,"
            "     merchant String,"
            "     country String,"
            "     total_tx UInt64,"
            "     fraud_tx UInt64,"
            "     total_amount Decimal(18, 2),"
            "     saved_amount Decimal(18, 2)"
            " )"
            " ENGINE = ReplicatedSummingMergeTree('/clickhouse/tables/{shard}/dm_daily_fraud_stats', '{replica}')"
            " ORDER BY (event_date, country, merchant);",
            clickhouse_conn_id='ch_conn'
        )

        create_daily_onl = ClickHouseOperator(
            task_id='create_daily_onl',
            sql=
            "CREATE MATERIALIZED VIEW IF NOT EXISTS mv_daily_online ON CLUSTER 'my_cluster' TO dm_daily_fraud_stats AS"
            " SELECT"
            "     toDate(created_at) as event_date, merchant, country,"
            "     1 as total_tx,"
            "     if(result = 'FRAUD', 1, 0) as fraud_tx,"
            "     amount as total_amount,"
            "     if(result = 'FRAUD', amount, 0) as saved_amount"
            " FROM dm_transaction_online;",
            clickhouse_conn_id='ch_conn'
        )

        create_daily_offl = ClickHouseOperator(
            task_id='create_daily_offl',
            sql=
            "CREATE MATERIALIZED VIEW IF NOT EXISTS mv_daily_offline ON CLUSTER 'my_cluster' TO dm_daily_fraud_stats AS"
            " SELECT"
            "     toDate(created_at_dttm) as event_date, merchant, country,"
            "     1 as total_tx,"
            "     if(result = 'FRAUD', 1, 0) as fraud_tx,"
            "     toDecimal64(amount, 2) as total_amount,"
            "     if(result = 'FRAUD', toDecimal64(amount, 2), 0) as saved_amount"
            " FROM dm_transaction_offline;",
            clickhouse_conn_id='ch_conn'
        )

        create_uni = ClickHouseOperator(
            task_id='create_uni',
            sql=
            "CREATE VIEW IF NOT EXISTS v_unified_transactions ON CLUSTER 'my_cluster' AS"
            " SELECT transaction_id as tx_id, created_at as dt, account_id, amount, merchant, country, result, rules_triggered, 'online' as layer FROM dm_transaction_online"
            " UNION ALL"
            " SELECT transaction_num as tx_id, created_at_dttm as dt, toUInt64(account_id), toDecimal64(amount, 2) as amount, merchant, country, result, rules_triggered, 'offline' as layer FROM dm_transaction_offline;",
            clickhouse_conn_id='ch_conn'
        )

        [create_offline, create_online, create_kafka] >> create_mv_kafka
        create_client >> create_client_mv
        create_fraud >> [create_daily_offl, create_daily_onl]
        [create_client_mv, create_daily_offl, create_daily_onl] >> create_uni

    trigger_child1 = TriggerDagRunOperator(
        task_id="trigger_next_dag1",
        trigger_dag_id="transactions_kafka_loader",  # Укажите реальный ID
        wait_for_completion=False,  # Не ждать завершения дочернего
        poke_interval=20
    )

    trigger_child2 = TriggerDagRunOperator(
        task_id="trigger_next_dag2",
        trigger_dag_id="csv_to_postgres_dag",  # Укажите реальный ID
        wait_for_completion=False,  # Не ждать завершения дочернего
        poke_interval=20
    )

    section_1 >> section_2 >> [trigger_child1, trigger_child2]
