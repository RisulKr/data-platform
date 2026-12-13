with source_data as (
    select *
    from {{ source('world_bank', 'world_bank_indicators_gdp') }}
),

source_rows as (
    select count(*) as src_rows
    from source_data
),

target_rows as (
    select count(*) as tgt_rows
    from {{ ref('stg_world_bank_indicators_gdp') }}
)

select
    src_rows,
    tgt_rows
from source_rows
cross join target_rows
where src_rows != tgt_rows