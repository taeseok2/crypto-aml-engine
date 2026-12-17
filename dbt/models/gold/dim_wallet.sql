-- One row per wallet seen as a sender, receiver, or sanctions list entry.
with wallets as (
    select from_wallet as wallet_address from {{ ref('brz_transactions') }}
    union
    select to_wallet from {{ ref('brz_transactions') }}
    union
    select wallet_address from {{ ref('brz_sanctioned_wallets') }}
)
select
    md5(w.wallet_address)                     as wallet_key,
    w.wallet_address,
    l.label                                   as attribution_label,
    l.category                                as attribution_category,
    coalesce(l.is_exchange, false)            as is_exchange,
    coalesce(l.is_mixer, false)               as is_mixer,
    coalesce(s.is_active, false)              as is_sanctioned,
    s.list_name                               as sanctions_list,
    a.first_seen_ts,
    a.last_seen_ts
from wallets w
left join {{ ref('brz_wallet_labels') }}      l on l.wallet_address = w.wallet_address
left join {{ ref('brz_sanctioned_wallets') }} s on s.wallet_address = w.wallet_address
left join {{ ref('slv_wallet_activity') }}    a on a.wallet_address = w.wallet_address
