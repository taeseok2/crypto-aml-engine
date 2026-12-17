select
    exception_id,
    batch_id,
    record_uid,
    tx_id,
    wallet_address,
    rule_code,
    upper(severity) as severity,
    field_name,
    field_value,
    amount_usd,
    is_quarantined,
    detected_at,
    resolved_at,
    resolution_note
from {{ source('warehouse', 'audit_exceptions') }}
