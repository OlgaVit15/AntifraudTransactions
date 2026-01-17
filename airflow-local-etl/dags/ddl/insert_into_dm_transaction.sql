WITH base AS (
    SELECT
        transaction_num ,
	    created_at_dttm ,
	    account_id      ,
	    amount          ,
	    currency        ,
	    merchant        ,
	    country         ,
	    source          ,
	    loaded_dttm     ,
        changed_dttm    ,
        row_number() over (partition by transaction_num order by src.loaded_dttm) as rn
    FROM stg.kafka_transactions src
)
, src as (
    SELECT
        transaction_num ,
	    created_at_dttm ,
	    account_id      ,
	    amount          ,
	    currency        ,
	    merchant        ,
	    country         ,
	    source          ,
	    loaded_dttm     ,
        changed_dttm
    FROM base src
    where src.rn = 1
)
INSERT INTO dds.dm_transaction (
    transaction_num ,
    created_at_dttm ,
    account_id      ,
    amount          ,
    currency        ,
    merchant        ,
    country         ,
    source          ,
    loaded_dttm     ,
    dds_changed_dttm
)
SELECT
        transaction_num ,
	    created_at_dttm ,
	    account_id      ,
	    amount          ,
	    currency        ,
	    merchant        ,
	    country         ,
	    source          ,
	    loaded_dttm     ,
        now() as dds_changed_dttm
FROM src
on conflict (transaction_num, loaded_dttm, source) do
update set
        created_at_dttm = EXCLUDED.created_at_dttm,
        account_id = EXCLUDED.account_id,
        amount = EXCLUDED.amount,
        currency = EXCLUDED.currency,
        country = EXCLUDED.country,
        merchant = EXCLUDED.merchant,
        source = EXCLUDED.currency,
        dds_changed_dttm = now();