-- Ported from legacy view v_rule_structuring (sql/02_anomaly_rules.sql).
SELECT
    from_wallet                     AS wallet_address,
    'STRUCTURING'                   AS rule_code,
    COUNT(*)                        AS flagged_leg_count,
    MAX(win_tx_count)               AS peak_window_legs,
    ROUND(MAX(win_sum_usd), 2)      AS peak_window_usd,
    ROUND(AVG(amount_usd), 2)       AS avg_leg_usd,
    COUNT(DISTINCT to_wallet)       AS distinct_beneficiaries,
    MIN(win_start_ts)               AS first_flagged_ts,
    MAX(tx_ts)                      AS last_flagged_ts
FROM {{ ref('slv_structuring_window') }}
WHERE is_structuring
GROUP BY from_wallet
