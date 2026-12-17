-- Ported from legacy view v_rule_pass_through (sql/02_anomaly_rules.sql).
SELECT
    wallet_address,
    'PASS_THROUGH'                    AS rule_code,
    COUNT(*)                          AS hop_count,
    MIN(dwell_minutes)                AS fastest_dwell_minutes,
    ROUND(AVG(dwell_minutes), 1)      AS avg_dwell_minutes,
    ROUND(MAX(retention_ratio), 4)    AS max_retention_ratio,
    ROUND(SUM(outbound_usd), 2)       AS forwarded_usd,
    COUNT(DISTINCT destination_wallet) AS distinct_destinations,
    MIN(inbound_ts)                   AS first_hop_ts,
    MAX(outbound_ts)                  AS last_hop_ts
FROM {{ ref('slv_pass_through_hops') }}
GROUP BY wallet_address
