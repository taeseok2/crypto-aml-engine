-- Ported from legacy view v_rule_hits (sql/02_anomaly_rules.sql).
SELECT wallet_address, rule_code, flagged_leg_count AS event_count,
       peak_window_usd AS exposure_usd, first_flagged_ts AS first_seen_ts,
       last_flagged_ts AS last_seen_ts
FROM {{ ref('slv_rule_structuring') }}
UNION ALL
SELECT wallet_address, rule_code, hop_count, forwarded_usd, first_hop_ts, last_hop_ts
FROM {{ ref('slv_rule_pass_through') }}
UNION ALL
SELECT f.wallet_address, 'SANCTIONS', COUNT(*), ROUND(SUM(f.amount_usd), 2),
       MIN(f.tx_ts), MAX(f.tx_ts)
FROM {{ ref('slv_wallet_flow') }} f
JOIN {{ ref('brz_sanctioned_wallets') }} s
  ON s.wallet_address = f.counterparty AND s.is_active
GROUP BY f.wallet_address
