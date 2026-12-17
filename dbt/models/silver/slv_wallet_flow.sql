-- Ported from legacy view v_wallet_flow (sql/02_anomaly_rules.sql).
SELECT to_wallet   AS wallet_address, from_wallet AS counterparty,
       tx_id, tx_ts, tx_date, amount_usd, amount_satoshi, chain, 'IN'  AS direction
FROM {{ ref('brz_transactions') }}
UNION ALL
SELECT from_wallet AS wallet_address, to_wallet   AS counterparty,
       tx_id, tx_ts, tx_date, amount_usd, amount_satoshi, chain, 'OUT' AS direction
FROM {{ ref('brz_transactions') }}
