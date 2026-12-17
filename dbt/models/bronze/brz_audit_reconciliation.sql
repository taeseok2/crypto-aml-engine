select
    recon_id, batch_id, source_row_count, target_row_count, quarantined_row_count,
    source_sum_usd, target_sum_usd, quarantined_sum_usd,
    variance_rows, variance_usd, exception_rate_pct, status, failure_reason, checked_at
from {{ source('warehouse', 'audit_reconciliation') }}
