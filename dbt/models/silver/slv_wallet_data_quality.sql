-- Ported from legacy view v_wallet_data_quality (sql/03_risk_scoring.sql).
SELECT
    wallet_address,
    COUNT(*)                                                          AS exception_count,
    SUM(CASE WHEN severity IN ('CRITICAL', 'HIGH') THEN 1 ELSE 0 END) AS severe_exception_count
FROM {{ ref('brz_audit_exceptions') }}
WHERE wallet_address IS NOT NULL
  AND resolved_at IS NULL
GROUP BY wallet_address
