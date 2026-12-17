-- Ported from legacy view v_sanction_exposure (sql/03_risk_scoring.sql).
SELECT
    f.wallet_address,
    COUNT(*)                     AS sanctioned_tx_count,
    ROUND(SUM(f.amount_usd), 2)  AS sanctioned_usd,
    MAX(s.risk_weight)           AS max_list_weight,
    FIRST(s.list_name ORDER BY s.risk_weight DESC, s.list_name) AS list_name,
    FIRST(s.entity_name ORDER BY s.risk_weight DESC, s.list_name) AS sanctioned_entity
FROM {{ ref('slv_wallet_flow') }} f
JOIN {{ ref('brz_sanctioned_wallets') }} s
  ON s.wallet_address = f.counterparty
 AND s.is_active
GROUP BY f.wallet_address
