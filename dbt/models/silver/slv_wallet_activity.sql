-- Ported from legacy view v_wallet_activity (sql/03_risk_scoring.sql).
SELECT
    wallet_address,
    COUNT(*)                                                              AS tx_count,
    COUNT(DISTINCT counterparty)                                          AS counterparty_count,
    ROUND(SUM(amount_usd), 2)                                             AS volume_usd,
    ROUND(SUM(CASE WHEN direction = 'IN'  THEN amount_usd ELSE 0 END), 2) AS inflow_usd,
    ROUND(SUM(CASE WHEN direction = 'OUT' THEN amount_usd ELSE 0 END), 2) AS outflow_usd,
    MIN(tx_ts)                                                            AS first_seen_ts,
    MAX(tx_ts)                                                            AS last_seen_ts,
    GREATEST(date_diff('day', MIN(tx_ts), MAX(tx_ts)), 1)                 AS active_days
FROM {{ ref('slv_wallet_flow') }}
GROUP BY wallet_address
