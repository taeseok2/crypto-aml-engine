select rule_code, weight, description
from {{ source('warehouse', 'ref_risk_weight') }}
