-- Ported from legacy view v_structuring_window (sql/02_anomaly_rules.sql).
WITH thresholds AS (
    SELECT
        MAX(CASE WHEN threshold_key = 'STRUCTURING_BAND_LOW'  THEN threshold_val END) AS band_low,
        MAX(CASE WHEN threshold_key = 'STRUCTURING_BAND_HIGH' THEN threshold_val END) AS band_high,
        MAX(CASE WHEN threshold_key = 'STRUCTURING_MIN_TX'    THEN threshold_val END) AS min_tx
    FROM {{ ref('brz_ref_threshold') }}
),
banded AS (            -- keep only legs sitting inside the sub-threshold band
    SELECT t.tx_id, t.tx_ts, t.from_wallet, t.to_wallet, t.amount_usd,
           th.min_tx, th.band_low, th.band_high
    FROM {{ ref('brz_transactions') }} t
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
FROM windowed
