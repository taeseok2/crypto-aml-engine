{{
    config(
        materialized='incremental',
        unique_key='tx_id',
        incremental_strategy='delete+insert',
        on_schema_change='fail'
    )
}}
-- Grain: one row per transaction leg that cleared quarantine.
-- Incremental: a run only scans batches ingested after the latest one already in the fact.
select
    t.tx_id,
    t.record_uid,
    cast(strftime(t.tx_date, '%Y%m%d') as integer) as date_key,
    t.tx_date,
    t.tx_ts,
    md5(t.from_wallet)                              as from_wallet_key,
    md5(t.to_wallet)                                as to_wallet_key,
    t.amount_satoshi,
    t.price_usd,
    t.amount_usd,
    t.chain,
    t.batch_id,
    t.ingested_at
from {{ ref('brz_transactions') }} t
{% if is_incremental() %}
where t.ingested_at > (select coalesce(max(ingested_at), '1900-01-01'::timestamptz) from {{ this }})
{% endif %}
