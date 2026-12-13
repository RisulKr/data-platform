CREATE TABLE IF NOT EXISTS raw.world_bank_indicators
(
    country_id String,
    country_iso3 String,
    country_name String,

    indicator_code String,
    indicator_name String,

    year UInt16,
    value Nullable(Float64),

    unit String,
    obs_status String,
    decimal Nullable(Int32),

    source_id UInt16,
    is_aggregate UInt8,

    api_page UInt16,
    raw_object_key String,
    fetched_at DateTime64(3, 'UTC')
)
ENGINE = MergeTree
ORDER BY
(
    indicator_code,
    country_iso3,
    year,
    fetched_at
);