-- Ported from legacy view v_pass_through_hops (sql/02_anomaly_rules.sql).
WITH thresholds AS (
    SELECT
        MAX(CASE WHEN threshold_key = 'PASSTHROUGH_MAX_MINUTES' THEN threshold_val END) AS max_minutes,
        MAX(CASE WHEN threshold_key = 'PASSTHROUGH_MIN_RATIO'   THEN threshold_val END) AS min_ratio
    FROM {{ ref('brz_ref_threshold') }}
),
sequenced AS (
    SELECT
        wallet_address, counterparty, tx_id, tx_ts, amount_usd, direction, chain,
        LAG(direction)    OVER w AS prev_direction,
        LAG(amount_usd)   OVER w AS prev_amount_usd,
        LAG(tx_ts)        OVER w AS prev_tx_ts,
        LAG(counterparty) OVER w AS inbound_counterparty,
        LAG(tx_id)        OVER w AS inbound_tx_id
    FROM {{ ref('slv_wallet_flow') }}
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
  AND s.amount_usd >= s.prev_amount_usd * t.min_ratio
