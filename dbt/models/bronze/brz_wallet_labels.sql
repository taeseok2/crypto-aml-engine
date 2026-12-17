select wallet_address, label, category, is_exchange, is_mixer
from {{ source('warehouse', 'wallet_labels') }}
