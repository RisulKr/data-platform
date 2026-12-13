with source_data as (

    select *
    from {{ source('world_bank', 'world_bank_indicators_gdp') }}

),

renamed as (

    select
        source_id,
        country_id,
        country_iso3 as country_code,
        country_name,

        indicator_code,
        indicator_name,

        toInt32(year) as year,
        toFloat64(value) as value,

        unit,
        obs_status,
        decimal,

        toUInt8(is_aggregate) as is_aggregate,

        api_page,
        raw_object_key,
        fetched_at

    from source_data

)

select *
from renamed