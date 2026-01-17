WITH max_dt as (
    select max(dds_changed_dttm) as max_dttm from dds.dm_transaction_processed where source = '{{ params.src }}'
)
, base AS (
    SELECT
        transaction_num ,
	    created_at_dttm ,
	    account_id      ,
	    amount          ,
	    case when currency = 'USD' then amount*80 when currency = 'EUR' then amount*90 else amount end as amount_rub,
	    currency        ,
	    merchant        ,
	    country         ,
	    source          ,
	    loaded_dttm     ,
        dds_changed_dttm    ,
        row_number() over (partition by transaction_num, source order by loaded_dttm) as rn
    FROM dds.dm_transaction
    where dds_changed_dttm > (select coalesce(max_dttm, cast('1900-01-01' as timestamp)) from max_dt) and source = '{{ params.src }}'
)
, rule_1 as (
    select
        transaction_num,
        account_id,
        created_at_dttm,
        amount,
        amount_rub,
        currency,
        source,
        1 as rule1_flg,
        r.rule_code
    from base src
    inner join dds.dm_rule r
        on r.rule_id = 1
    where src.rn = 1 and amount_rub > threshold
)
, agg_rule_2 as (
    select
        transaction_num,
        account_id,
        created_at_dttm,
        source,
        row_number() over (partition by account_id, date_trunc('minute',created_at_dttm) order by created_at_dttm asc) as rn
    from base src
    where src.rn = 1
)
, rule_2 as (
    select
        transaction_num,
        account_id,
        created_at_dttm,
        source,
        1 as rule2_flg,
        r.rule_code
    from agg_rule_2 src
    inner join dds.dm_rule r
        on r.rule_id = 2
    where rn > threshold
)
, agg_rule_3 as (
    select
        transaction_num,
        account_id,
        created_at_dttm,
        source,
        country,
        lag(country, 1, null) over (partition by account_id order by created_at_dttm desc) as country_prev,
        lag(created_at_dttm, 1, null) over (partition by account_id order by created_at_dttm desc) as created_at_dttm_prev
    from base src
    where src.rn = 1
)
, rule_3 as (
    select
        transaction_num,
        account_id,
        created_at_dttm,
        source,
        country,
        1 as rule3_flg,
        r.rule_code
    from agg_rule_3 src
    inner join dds.dm_rule r
        on r.rule_id = 3
    where country_prev is not null and created_at_dttm_prev is not null and country <> coalesce(country_prev,'')
        and EXTRACT(EPOCH FROM (created_at_dttm - created_at_dttm_prev)) / 60 < threshold
)
, src as (
    SELECT
        src.transaction_num ,
	    src.created_at_dttm,
	    src.account_id     ,
	    src.amount         ,
	    src.currency       ,
	    src.merchant       ,
	    src.country        ,
	    src.source         ,
	    src.loaded_dttm    ,
	    case when r1.transaction_num is not null or r2.transaction_num is not null or r3.transaction_num is not null then 'FRAUD'
	        else 'APPROVED'
	    end as result,
	    coalesce(r1.rule_code,r2.rule_code,r3.rule_code) as rules_triggered,
        dds_changed_dttm
    FROM base src
    left join rule_1 as r1 on src.transaction_num = r1.transaction_num
    left join rule_2 as r2 on src.transaction_num = r2.transaction_num
    left join rule_3 as r3 on src.transaction_num = r3.transaction_num
    where src.rn = 1
)
INSERT INTO dds.dm_transaction_processed (
    transaction_num ,
	created_at_dttm ,
	account_id      ,
	amount          ,
	currency        ,
	merchant        ,
	country         ,
	source          ,
	loaded_dttm     ,
	result,
	rules_triggered,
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
	    result,
	    rules_triggered,
        now() as dds_changed_dttm
FROM src
on conflict (transaction_num, source, loaded_dttm) do
update set
        created_at_dttm = EXCLUDED.created_at_dttm,
        account_id = EXCLUDED.account_id,
        amount = EXCLUDED.amount,
        currency = EXCLUDED.currency,
        country = EXCLUDED.country,
        merchant = EXCLUDED.merchant,
        source = EXCLUDED.currency,
        result = EXCLUDED.result,
	    rules_triggered = EXCLUDED.rules_triggered,
        dds_changed_dttm = now();