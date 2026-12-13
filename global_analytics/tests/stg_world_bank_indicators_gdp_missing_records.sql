with source_data as (
    select
        source_id,
        country_id,
        country_iso3 as country_code,
        toInt32(year) as year
    from {{ source('world_bank', 'world_bank_indicators_gdp') }}
),

target_data as (
    select
        source_id,
        country_id,
        country_code,
        year
    from {{ ref('stg_world_bank_indicators_gdp') }}
)

select
    s.source_id,
    s.country_id,
    s.country_code,
    s.year
from source_data s
left join target_data t
    on s.source_id = t.source_id
    and s.country_id = t.country_id
    and s.country_code = t.country_code
    and s.year = t.year
where t.source_id is null