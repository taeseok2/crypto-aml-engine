-- sql/02_anomaly_rules.sql
-- Typology detection. Pure SQL over `transactions`: CTEs + window functions,
-- no procedural code, so rules can be reviewed by Compliance without reading Python.

-- ---------------------------------------------------------------------------
-- Directional event stream: one row per wallet per leg of a transaction.
-- Both anomaly rules and the risk model read from this.
-- ---------------------------------------------------------------------------
CREATE OR REPLACE VIEW v_wallet_flow AS
SELECT to_wallet   AS wallet_address, from_wallet AS counterparty,
       tx_id, tx_ts, tx_date, amount_usd, amount_satoshi, chain, 'IN'  AS direction
FROM transactions
UNION ALL
SELECT from_wallet AS wallet_address, to_wallet   AS counterparty,
       tx_id, tx_ts, tx_date, amount_usd, amount_satoshi, chain, 'OUT' AS direction
FROM transactions;

-- ===========================================================================
-- RULE A: STRUCTURING / SMURFING
-- 3+ outbound transfers of $9,000-$9,999 from one wallet inside a rolling 24h
-- window. SUM()/COUNT() OVER with a RANGE frame evaluates the window at every
-- transaction, so the detection is continuous rather than calendar-day bucketed.
-- ===========================================================================
CREATE OR REPLACE VIEW v_structuring_window AS
WITH thresholds AS (
    SELECT
        MAX(CASE WHEN threshold_key = 'STRUCTURING_BAND_LOW'  THEN threshold_val END) AS band_low,
        MAX(CASE WHEN threshold_key = 'STRUCTURING_BAND_HIGH' THEN threshold_val END) AS band_high,
        MAX(CASE WHEN threshold_key = 'STRUCTURING_MIN_TX'    THEN threshold_val END) AS min_tx
    FROM ref_threshold
),
banded AS (            -- keep only legs sitting inside the sub-threshold band
    SELECT t.tx_id, t.tx_ts, t.from_wallet, t.to_wallet, t.amount_usd,
           th.min_tx, th.band_low, th.band_high
    FROM transactions t
    CROSS JOIN thresholds th
    WHERE t.amount_usd >= th.band_low
      AND t.amount_usd <= th.band_high
),
windowed AS (
    SELECT
        tx_id, tx_ts, from_wallet, to_wallet, amount_usd, min_tx,
        COUNT(*)        OVER w AS win_tx_count,
        SUM(amount_usd) OVER w AS win_sum_usd,
        MIN(tx_ts)      OVER w AS win_start_ts,
        LAG(tx_ts)  OVER (PARTITION BY from_wallet ORDER BY tx_ts) AS prev_tx_ts,
        LEAD(tx_ts) OVER (PARTITION BY from_wallet ORDER BY tx_ts) AS next_tx_ts
    FROM banded
    WINDOW w AS (
        PARTITION BY from_wallet
        ORDER BY tx_ts
        RANGE BETWEEN INTERVAL 24 HOURS PRECEDING AND CURRENT ROW
    )
)
SELECT
    *,
    date_diff('minute', prev_tx_ts, tx_ts) AS minutes_since_prev_leg,
    date_diff('minute', tx_ts, next_tx_ts) AS minutes_to_next_leg,
    (win_tx_count >= min_tx)               AS is_structuring
FROM windowed;

CREATE OR REPLACE VIEW v_rule_structuring AS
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
FROM v_structuring_window
WHERE is_structuring
GROUP BY from_wallet;

-- ===========================================================================
-- RULE B: RAPID PASS-THROUGH VELOCITY
-- LAG over the directional stream pairs each outbound leg with the inbound leg
-- that immediately preceded it at the same wallet. A short dwell time plus a
-- high retention ratio is the signature of a layering hop.
-- ===========================================================================
CREATE OR REPLACE VIEW v_pass_through_hops AS
WITH thresholds AS (
    SELECT
        MAX(CASE WHEN threshold_key = 'PASSTHROUGH_MAX_MINUTES' THEN threshold_val END) AS max_minutes,
        MAX(CASE WHEN threshold_key = 'PASSTHROUGH_MIN_RATIO'   THEN threshold_val END) AS min_ratio
    FROM ref_threshold
),
sequenced AS (
    SELECT
        wallet_address, counterparty, tx_id, tx_ts, amount_usd, direction, chain,
        LAG(direction)    OVER w AS prev_direction,
        LAG(amount_usd)   OVER w AS prev_amount_usd,
        LAG(tx_ts)        OVER w AS prev_tx_ts,
        LAG(counterparty) OVER w AS inbound_counterparty,
        LAG(tx_id)        OVER w AS inbound_tx_id
    FROM v_wallet_flow
    WINDOW w AS (PARTITION BY wallet_address ORDER BY tx_ts, direction)
)
SELECT
    s.wallet_address,
    s.inbound_counterparty                          AS source_wallet,
    s.counterparty                                  AS destination_wallet,
    s.inbound_tx_id,
    s.tx_id                                         AS outbound_tx_id,
    s.prev_tx_ts                                    AS inbound_ts,
    s.tx_ts                                         AS outbound_ts,
    ROUND(s.prev_amount_usd, 2)                     AS inbound_usd,
    ROUND(s.amount_usd, 2)                          AS outbound_usd,
    date_diff('minute', s.prev_tx_ts, s.tx_ts)      AS dwell_minutes,
    ROUND(s.amount_usd / NULLIF(s.prev_amount_usd, 0), 4) AS retention_ratio,
    s.chain
FROM sequenced s
CROSS JOIN thresholds t
WHERE s.direction = 'OUT'
  AND s.prev_direction = 'IN'
  AND s.prev_amount_usd > 0
  AND date_diff('minute', s.prev_tx_ts, s.tx_ts) BETWEEN 0 AND t.max_minutes
  AND s.amount_usd >= s.prev_amount_usd * t.min_ratio;

CREATE OR REPLACE VIEW v_rule_pass_through AS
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
FROM v_pass_through_hops
GROUP BY wallet_address;

-- ---------------------------------------------------------------------------
-- Unified rule-hit feed consumed by the risk model and the case queue tags.
-- ---------------------------------------------------------------------------
CREATE OR REPLACE VIEW v_rule_hits AS
SELECT wallet_address, rule_code, flagged_leg_count AS event_count,
       peak_window_usd AS exposure_usd, first_flagged_ts AS first_seen_ts,
       last_flagged_ts AS last_seen_ts
FROM v_rule_structuring
UNION ALL
SELECT wallet_address, rule_code, hop_count, forwarded_usd, first_hop_ts, last_hop_ts
FROM v_rule_pass_through
UNION ALL
SELECT f.wallet_address, 'SANCTIONS', COUNT(*), ROUND(SUM(f.amount_usd), 2),
       MIN(f.tx_ts), MAX(f.tx_ts)
FROM v_wallet_flow f
JOIN sanctioned_wallets s
  ON s.wallet_address = f.counterparty AND s.is_active
GROUP BY f.wallet_address;
