-- Fails if the most recent batch did not reconcile to zero row and dollar variance.
select batch_id, status, variance_rows, variance_usd
from {{ ref('brz_audit_reconciliation') }}
qualify row_number() over (order by checked_at desc) = 1
  and (status <> 'PASS' or variance_rows <> 0 or variance_usd <> 0)
