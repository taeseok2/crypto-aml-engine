select
    tx_id,
    record_uid,
    tx_ts,
    tx_date,
    from_wallet,
    to_wallet,
    amount_satoshi,
    cast(price_usd as decimal(18, 2))  as price_usd,
    cast(amount_usd as decimal(20, 2)) as amount_usd,
    chain,
    source_system,
    batch_id,
    source_file,
    ingested_at
from {{ source('warehouse', 'transactions') }}
