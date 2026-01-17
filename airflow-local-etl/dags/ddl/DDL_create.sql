--создание схем
create schema if not exists ods;
create schema if not exists stg;
create schema if not exists dds;
--========= ODS ==================================
--настроечная таблица ods
create table if not exists ods.settings (
id SERIAL PRIMARY KEY,
settings_key VARCHAR(200) NOT NULL CONSTRAINT stg_settings_constraint UNIQUE,
settings JSON
);

--транзакции input stream
create table if not exists ods.kafka_transactions (
    transaction_id SERIAL PRIMARY KEY,
    transaction_num VARCHAR(200) NOT NULL,
    transaction_info JSON,
    kafka_loaded_dttm TIMESTAMP NOT NULL,
    changed_dttm TIMESTAMP DEFAULT NOW(),
    UNIQUE (transaction_num, kafka_loaded_dttm)
);

--========= STG ==================================
--настроечная таблица STG
create table if not exists stg.settings (
id SERIAL PRIMARY KEY,
settings_key VARCHAR(200) NOT NULL CONSTRAINT stg_settings_constraint UNIQUE,
settings JSON
);

--транзакции
create table if not exists stg.kafka_transactions (
	transaction_num VARCHAR(200) NOT NULL,
	created_at_dttm TIMESTAMP,
	account_id INT,
	amount DECIMAL(15,5) DEFAULT 0,
	currency VARCHAR(50),
	merchant VARCHAR(200),
	country VARCHAR(200),
	source VARCHAR(200),
	loaded_dttm TIMESTAMP,
    changed_dttm TIMESTAMP
);

--========= DDS ==================================
--Правила
create table if not exists dds.dm_rule (
    rule_id int not null primary key,
    rule_code varchar(100),
    rule_name varchar(100),
    rule_description varchar(500),
    threshold int,
    created_at timestamp,
    dds_changed_dttm timestamp
);
insert into dds.dm_rule values
(1, 'high_amount', 'ограничение максимальной суммы перевода', 'превышение максимальной суммы перевода', 90000, now(), now()),
(2, 'velocity_rule', 'ограничение количества тразакций / мин', 'превышение максимально возмолжного кол-ва транзакций за 1 мин', 3, now(), now()),
(3, 'country_rule', 'ограничение времени изменения страны назначения перевода', 'превышение лимита по времени изменения страны назначения перевода', 1, now(), now())
on conflict (rule_id) do nothing;

--Транзакция
create table if not exists dds.dm_transaction (
	transaction_num VARCHAR(200) NOT NULL,
	created_at_dttm TIMESTAMP,
	account_id INT,
	amount DECIMAL(15,5) DEFAULT 0,
	currency VARCHAR(50),
	merchant VARCHAR(200),
	country VARCHAR(200),
	source VARCHAR(200),
	loaded_dttm TIMESTAMP,
	dds_changed_dttm TIMESTAMP,
	UNIQUE(transaction_num, loaded_dttm, source)
);

--Обработанные транзакции
create table if not exists dds.dm_transaction_processed (
	transaction_num VARCHAR(200) NOT NULL,
	created_at_dttm TIMESTAMP,
	account_id INT,
	amount DECIMAL(15,5) DEFAULT 0,
	currency VARCHAR(50),
	merchant VARCHAR(200),
	country VARCHAR(200),
	source VARCHAR(200),
	loaded_dttm TIMESTAMP,
	result VARCHAR(100),
	rules_triggered VARCHAR(200),
	dds_changed_dttm TIMESTAMP,
	UNIQUE(transaction_num, source, loaded_dttm)
);