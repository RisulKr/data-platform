select
    source_id,
    country_id,
    indicator_code,
    year,
    count(*) as duplicate_count
from {{ ref('stg_world_bank_indicators_gdp') }}
group by
    source_id,
    country_id,
    indicator_code,
    year
having count(*) > 1