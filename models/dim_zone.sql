select zone_id, borough, zone_name
from {{ source('landing', 'raw_zones') }}
