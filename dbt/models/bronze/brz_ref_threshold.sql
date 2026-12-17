select threshold_key, threshold_val, description
from {{ source('warehouse', 'ref_threshold') }}
