-- Ported from legacy view v_case_queue (sql/03_risk_scoring.sql).
WITH tags AS (
    SELECT wallet_address, string_agg(rule_code, ', ' ORDER BY rule_code) AS rule_tags
    FROM (SELECT DISTINCT wallet_address, rule_code FROM {{ ref('slv_rule_hits') }})
    GROUP BY wallet_address
)
SELECT
    r.wallet_address,
    r.risk_score,
    r.risk_tier,
    r.is_mandatory_review,
    COALESCE(t.rule_tags, 'NONE') AS rule_tags,
    CONCAT_WS(' | ',
        CASE WHEN r.sanctioned_tx_count > 0
             THEN 'Sanctioned counterparty x' || r.sanctioned_tx_count
                  || ' (' || COALESCE(r.list_name, 'n/a') || ', $'
                  || CAST(ROUND(r.sanctioned_usd, 0) AS VARCHAR) || ' exposure)' END,
        CASE WHEN r.structuring_leg_count > 0
             THEN 'Structuring: ' || r.structuring_peak_legs || ' legs in 24h, peak $'
                  || CAST(ROUND(r.structuring_peak_usd, 0) AS VARCHAR) END,
        CASE WHEN r.pass_through_hops > 0
             THEN 'Pass-through: ' || r.pass_through_hops || ' hops, fastest '
                  || COALESCE(CAST(r.fastest_dwell_minutes AS VARCHAR), 'n/a') || ' min' END,
        CASE WHEN r.severe_exception_count > 0
             THEN 'Open DQ findings x' || r.severe_exception_count END
    ) AS narrative,
    l.label    AS attribution_label,
    l.category AS attribution_category,
    r.volume_usd, r.tx_count, r.counterparty_count,
    r.first_seen_ts, r.last_seen_ts
FROM {{ ref('mart_wallet_risk_score') }} r
LEFT JOIN tags t          ON t.wallet_address = r.wallet_address
LEFT JOIN {{ ref('brz_wallet_labels') }} l ON l.wallet_address = r.wallet_address
WHERE r.risk_score > 0
