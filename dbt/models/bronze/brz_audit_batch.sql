select batch_id, source_file, source_row_count, source_sum_usd, started_at, completed_at
from {{ source('warehouse', 'audit_batch') }}
