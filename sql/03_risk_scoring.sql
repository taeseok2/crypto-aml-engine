-- sql/03_risk_scoring.sql
-- Weighted composite risk score (0-100) and the analyst case queue.
-- Weights live in ref_risk_weight; each component saturates at 1.0 so no single
-- signal can push the score past its allotted share.

CREATE OR REPLACE VIEW v_wallet_activity AS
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
FROM v_wallet_flow
GROUP BY wallet_address;

CREATE OR REPLACE VIEW v_sanction_exposure AS
SELECT
    f.wallet_address,
    COUNT(*)                     AS sanctioned_tx_count,
    ROUND(SUM(f.amount_usd), 2)  AS sanctioned_usd,
    MAX(s.risk_weight)           AS max_list_weight,
    FIRST(s.list_name ORDER BY s.risk_weight DESC, s.list_name) AS list_name,
    FIRST(s.entity_name ORDER BY s.risk_weight DESC, s.list_name) AS sanctioned_entity
FROM v_wallet_flow f
JOIN sanctioned_wallets s
  ON s.wallet_address = f.counterparty
 AND s.is_active
GROUP BY f.wallet_address;

CREATE OR REPLACE VIEW v_wallet_data_quality AS
SELECT
    wallet_address,
    COUNT(*)                                                          AS exception_count,
    SUM(CASE WHEN severity IN ('CRITICAL', 'HIGH') THEN 1 ELSE 0 END) AS severe_exception_count
FROM audit_exceptions
WHERE wallet_address IS NOT NULL
  AND resolved_at IS NULL
GROUP BY wallet_address;

-- ---------------------------------------------------------------------------
-- Composite score.
-- ---------------------------------------------------------------------------
CREATE OR REPLACE VIEW v_risk_score AS
WITH weights AS (
    SELECT
        MAX(CASE WHEN rule_code = 'SANCTIONS'    THEN weight END) AS w_sanctions,
        MAX(CASE WHEN rule_code = 'STRUCTURING'  THEN weight END) AS w_structuring,
        MAX(CASE WHEN rule_code = 'PASS_THROUGH' THEN weight END) AS w_pass_through,
        MAX(CASE WHEN rule_code = 'VELOCITY'     THEN weight END) AS w_velocity,
        MAX(CASE WHEN rule_code = 'DATA_QUALITY' THEN weight END) AS w_data_quality
    FROM ref_risk_weight
),
baseline AS (
    SELECT threshold_val AS tx_per_day_cap
    FROM ref_threshold WHERE threshold_key = 'VELOCITY_TX_PER_DAY'
),
components AS (
    SELECT
        a.wallet_address,
        a.tx_count, a.counterparty_count, a.volume_usd, a.inflow_usd, a.outflow_usd,
        a.first_seen_ts, a.last_seen_ts,
        a.tx_count::DOUBLE / a.active_days                 AS tx_per_day,
        COALESCE(x.sanctioned_tx_count, 0)                 AS sanctioned_tx_count,
        COALESCE(x.sanctioned_usd, 0)                      AS sanctioned_usd,
        x.list_name, x.sanctioned_entity,
        COALESCE(st.flagged_leg_count, 0)                  AS structuring_leg_count,
        COALESCE(st.peak_window_legs, 0)                   AS structuring_peak_legs,
        COALESCE(st.peak_window_usd, 0)                    AS structuring_peak_usd,
        COALESCE(pt.hop_count, 0)                          AS pass_through_hops,
        pt.fastest_dwell_minutes,
        COALESCE(pt.max_retention_ratio, 0)                AS max_retention_ratio,
        COALESCE(pt.forwarded_usd, 0)                      AS forwarded_usd,
        COALESCE(dq.exception_count, 0)                    AS exception_count,
        COALESCE(dq.severe_exception_count, 0)             AS severe_exception_count
    FROM v_wallet_activity a
    LEFT JOIN v_sanction_exposure    x  ON x.wallet_address  = a.wallet_address
    LEFT JOIN v_rule_structuring     st ON st.wallet_address = a.wallet_address
    LEFT JOIN v_rule_pass_through    pt ON pt.wallet_address = a.wallet_address
    LEFT JOIN v_wallet_data_quality  dq ON dq.wallet_address = a.wallet_address
),
scored AS (
    SELECT
        c.*,
        -- A sanctions hit is never a rounding error, so any hit earns 75% of the
        -- weight immediately. The remaining 25% scales with repetition and dollar
        -- exposure, so a wallet with one $19k contact does not tie with one that
        -- moved $250k across three contacts.
        w.w_sanctions    * CASE WHEN c.sanctioned_tx_count > 0
                                THEN LEAST(1.0, 0.75
                                     + 0.15 * LEAST(1.0, (c.sanctioned_tx_count - 1) / 2.0)
                                     + 0.10 * LEAST(1.0, c.sanctioned_usd / 100000.0))
                                ELSE 0 END                                       AS score_sanctions,
        -- A rule hit is already meaningful, so a triggered wallet earns 70% of the
        -- structuring weight at the 3-leg threshold and escalates from there.
        w.w_structuring  * CASE WHEN c.structuring_leg_count > 0
                                THEN LEAST(1.0, 0.70 + (c.structuring_peak_legs - 3) * 0.10)
                                ELSE 0 END                                       AS score_structuring,
        w.w_pass_through * CASE WHEN c.pass_through_hops > 0
                                THEN LEAST(1.0, 0.60 + (c.pass_through_hops - 1) * 0.20)
                                ELSE 0 END                                       AS score_pass_through,
        w.w_velocity     * LEAST(1.0, c.tx_per_day / NULLIF(b.tx_per_day_cap, 0)) AS score_velocity,
        w.w_data_quality * LEAST(1.0, c.severe_exception_count / 3.0)             AS score_data_quality
    FROM components c
    CROSS JOIN weights w
    CROSS JOIN baseline b
),
totalled AS (
    SELECT
        s.*,
        LEAST(100.0, score_sanctions + score_structuring + score_pass_through
                   + score_velocity + score_data_quality) AS raw_score
    FROM scored s
)
SELECT
    wallet_address,
    ROUND(raw_score, 1) AS risk_score,
    CASE
        WHEN raw_score >= 75 THEN 'CRITICAL'
        WHEN raw_score >= 50 THEN 'HIGH'
        WHEN raw_score >= 25 THEN 'MEDIUM'
        ELSE 'LOW'
    END AS risk_tier,
    ROUND(score_sanctions, 1)    AS score_sanctions,
    ROUND(score_structuring, 1)  AS score_structuring,
    ROUND(score_pass_through, 1) AS score_pass_through,
    ROUND(score_velocity, 1)     AS score_velocity,
    ROUND(score_data_quality, 1) AS score_data_quality,
    -- A direct contact with an active sanctions list is a mandatory review
    -- regardless of where the composite score lands. Kept as a separate flag so
    -- the score stays an honest ranking signal rather than being force-inflated.
    (sanctioned_tx_count > 0) AS is_mandatory_review,
    sanctioned_tx_count, sanctioned_usd, list_name, sanctioned_entity,
    structuring_leg_count, structuring_peak_legs, structuring_peak_usd,
    pass_through_hops, fastest_dwell_minutes, max_retention_ratio, forwarded_usd,
    ROUND(tx_per_day, 2) AS tx_per_day,
    tx_count, counterparty_count, volume_usd, inflow_usd, outflow_usd,
    exception_count, severe_exception_count,
    first_seen_ts, last_seen_ts
FROM totalled;

-- ---------------------------------------------------------------------------
-- Analyst case queue: highest score first, with rule trigger tags.
-- ---------------------------------------------------------------------------
CREATE OR REPLACE VIEW v_case_queue AS
WITH tags AS (
    SELECT wallet_address, string_agg(rule_code, ', ' ORDER BY rule_code) AS rule_tags
    FROM (SELECT DISTINCT wallet_address, rule_code FROM v_rule_hits)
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
FROM v_risk_score r
LEFT JOIN tags t          ON t.wallet_address = r.wallet_address
LEFT JOIN wallet_labels l ON l.wallet_address = r.wallet_address
WHERE r.risk_score > 0
ORDER BY r.is_mandatory_review DESC, r.risk_score DESC, r.volume_usd DESC;
