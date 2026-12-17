select wallet_address, list_name, program, entity_name, listed_on, risk_weight, is_active, loaded_at
from {{ source('warehouse', 'sanctioned_wallets') }}
