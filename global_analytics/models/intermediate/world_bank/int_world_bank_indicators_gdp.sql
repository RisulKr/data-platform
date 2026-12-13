select
        source_id,
        country_id,
        country_code,
        country_name,
        indicator_code,
        indicator_name,
        year,
        value,
        CASE WHEN unit = '' THEN 'Absent' ELSE unit END AS unit,
        CASE WHEN obs_status = '' THEN 'Undefined' ELSE obs_status END AS obs_status,
        decimal,
        is_aggregate,
        api_page,       
        raw_object_key,
        now() as updated_at
from {{ ref('stg_world_bank_indicators_gdp') }}