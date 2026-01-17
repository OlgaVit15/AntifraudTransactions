CREATE TABLE if not exists dm_transaction_offline on cluster my_cluster (
   transaction_num String,
   created_at_dttm DateTime64(3),
   account_id Int32,
   amount Decimal(15, 5) DEFAULT 0,
   currency String,
   merchant String,
   country String,
   source String,
   loaded_dttm DateTime64(3),
   result String,
   rules_triggered String,
   changed_dttm DateTime64
) ENGINE = ReplicatedMergeTree('/clickhouse/tables/{shard}/{database}/dm_transaction_offline_local', '{replica}')
ORDER BY (transaction_num, source, loaded_dttm );

CREATE TABLE if not exists dm_transaction_online ON CLUSTER 'my_cluster'"
(
transaction_id String,
created_at DateTime64(3),
account_id UInt64,
amount Decimal(18, 2),
currency String,
merchant String,
country String,
result String,
rules_triggered String,
source String,
kafka_loaded_dttm DateTime64,
changed_dttm DateTime64 default now()
)
ENGINE = ReplicatedMergeTree('/clickhouse/tables/{shard}/dm_transaction_online_local', '{replica}')
PARTITION BY toYYYYMM(created_at)
ORDER BY (account_id, created_at, transaction_id, source);

CREATE TABLE if not exists dm_transaction_kafka ON CLUSTER 'my_cluster' "
(
    transactionId String,
    accountId UInt64,
    amount Decimal(18, 2),
    currency String,
    country String,
    merchant String,
    createdAt DateTime64(3),
    source String,
    result String,
    rulesTriggered String
)
ENGINE = Kafka
SETTINGS
   kafka_broker_list = 'kafka:9092',
   kafka_topic_list = 'transaction-response-topic',
   kafka_group_name = 'clickhouse_consumer',
   kafka_format = 'JSONEachRow',
   kafka_num_consumers = 1,
   kafka_max_block_size = 65536;

CREATE MATERIALIZED VIEW IF NOT EXISTS mv_dm_transaction_online ON CLUSTER 'my_cluster'
TO dm_transaction_online
AS
SELECT
    transactionId as transaction_id,
    accountId as account_id,
    amount,
    currency,
    country,
    merchant ,
    createdAt as created_at,
    result,
    rulesTriggered as rules_triggered,
    source,
    toDateTime64(_timestamp, 3) as kafka_loaded_dttm
FROM dm_transaction_kafka;

CREATE TABLE IF NOT EXISTS dm_client_profiles_agg ON CLUSTER 'my_cluster' (
    account_id UInt64,
    total_amount_sum Decimal(18, 2),
    tx_count UInt64,
    last_tx_date DateTime64(3)
)
ENGINE = ReplicatedReplacingMergeTree('/clickhouse/tables/{shard}/dm_client_profiles_agg', '{replica}')
ORDER BY account_id;

CREATE MATERIALIZED VIEW IF NOT EXISTS mv_profiles_online ON CLUSTER 'my_cluster' TO dm_client_profiles_agg AS
select account_id, sumMerge(amount) as total_amount_sum, countMerge(count) as tx_count, maxMerge(created_at) as last_tx_date from (
SELECT account_id, sumState(amount) as amount, countState() as count, maxState(created_at) as created_at
FROM dm_transaction_online GROUP BY account_id;

CREATE MATERIALIZED VIEW IF NOT EXISTS mv_profiles_offline ON CLUSTER 'my_cluster' TO dm_client_profiles_agg AS
select account_id, sumMerge(amount) as total_amount_sum, countMerge(count) as tx_count, maxMerge(created_at) as last_tx_date from (
SELECT account_id, sumState(amount) as amount, countState() as count, maxState(created_at) as created_at
FROM dm_transaction_offline GROUP BY account_id
) GROUP BY account_id;


CREATE TABLE IF NOT EXISTS dm_daily_fraud_stats ON CLUSTER 'my_cluster' (
    event_date Date,
    merchant String,
    country String,
    total_tx SummingMergeTree(UInt64),
    fraud_tx SummingMergeTree(UInt64),
    total_amount SummingMergeTree(Decimal(18, 2)),
    saved_amount SummingMergeTree(Decimal(18, 2))
)
ENGINE = ReplicatedSummingMergeTree('/clickhouse/tables/{shard}/dm_daily_fraud_stats', '{replica}')
ORDER BY (event_date, country, merchant);

CREATE MATERIALIZED VIEW IF NOT EXISTS mv_daily_online ON CLUSTER 'my_cluster' TO dm_daily_fraud_stats AS
SELECT
    toDate(created_at) as event_date, merchant, country,
    1 as total_tx,
    if(result = 'FRAUD', 1, 0) as fraud_tx,
    amount as total_amount,
    if(result = 'FRAUD', amount, 0) as saved_amount
FROM dm_transaction_online;

CREATE MATERIALIZED VIEW IF NOT EXISTS mv_daily_offline ON CLUSTER 'my_cluster' TO dm_daily_fraud_stats AS
SELECT
    toDate(created_at_dttm) as event_date, merchant, country,
    1 as total_tx,
    if(result = 'FRAUD', 1, 0) as fraud_tx,
    toDecimal64(amount, 2) as total_amount,
    if(result = 'FRAUD', toDecimal64(amount, 2), 0) as saved_amount
FROM dm_transaction_offline;

CREATE VIEW IF NOT EXISTS v_unified_transactions ON CLUSTER 'my_cluster' AS
SELECT transaction_id as tx_id, created_at as dt, account_id, amount, merchant, country, result, rules_triggered, 'online' as layer FROM dm_transaction_online
UNION ALL
SELECT transaction_num as tx_id, created_at_dttm as dt, toUInt64(account_id), toDecimal64(amount, 2) as amount, merchant, country, result, rules_triggered, 'offline' as layer FROM dm_transaction_offline;
