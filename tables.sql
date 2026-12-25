-- sp-power-clickhouse-rs tables
-- Table names below assume the default CLICKHOUSE_TABLE_PREFIX ("sp_power_").
-- All DateTime values are inserted as unix timestamps (UTC).

-- One row per utility per scrape. Municipality / neighborhood stats are Nested columns
-- (query them with ARRAY JOIN, see README).
CREATE TABLE IF NOT EXISTS sp_power_outages (
    utility LowCardinality(String),               -- CPFL_PAULISTA, CPFL_PIRATININGA, CPFL_SANTACRUZ, ENEL_SP, EDP_SP, ELEKTRO
    total_outage_count UInt32,                    -- Number of outage events, including planned ones
    total_affected_count UInt32,                  -- Customers without power, including planned outages
    planned_outage_count Nullable(UInt32),        -- Planned (maintenance) part of total_outage_count
    planned_affected_count Nullable(UInt32),      -- Planned (maintenance) part of total_affected_count
    total_served_count Nullable(UInt32),          -- Customers served (NULL if the utility doesn't publish it)
    total_affected_percent Nullable(Float32),     -- Percent of customers without power
    municipality Nested(
        name LowCardinality(String),              -- Uppercase, without accents
        ibge_code UInt32,                         -- 7-digit IBGE municipality code (0 if unknown)
        outage_count UInt32,
        affected_count UInt32,
        served_count Nullable(UInt32),
        affected_percent Nullable(Float32),
        etr_time Nullable(DateTime)               -- Estimated time of restoration
    ),
    neighborhood Nested(                          -- Only neighborhoods with outages
        name LowCardinality(String),
        municipality_name LowCardinality(String),
        outage_count UInt32,
        affected_count UInt32,
        etr_time Nullable(DateTime)
    ),
    source_time Nullable(DateTime),               -- When the utility last refreshed its data
    time DateTime                                 -- Scrape time
) ENGINE = MergeTree() PARTITION BY toYYYYMM(time) ORDER BY (utility, time);

-- ONS measured load per area (30 minute). ONS revises past values, the latest revision wins.
CREATE TABLE IF NOT EXISTS sp_power_ons_load (
    area LowCardinality(String),                  -- SP (São Paulo state), or others from ONS_LOAD_AREAS
    load_mw Float32,                              -- Global load, including small distributed generation
    distributed_generation_mw Nullable(Float32),  -- Rooftop solar etc. (MMGD) part of load_mw, as reported by ONS
    time DateTime,                                -- End of the half hour
    updated_at DateTime                           -- When ONS last revised the value
) ENGINE = ReplacingMergeTree(updated_at) PARTITION BY toYYYYMM(time) ORDER BY (area, time);

-- ONS scheduled load per area (30 minute), today and tomorrow. The latest schedule wins.
CREATE TABLE IF NOT EXISTS sp_power_ons_load_forecast (
    area LowCardinality(String),
    load_mw Float32,
    time DateTime,                                -- End of the half hour being forecast
    updated_at DateTime                           -- When this value was first fetched
) ENGINE = ReplacingMergeTree(updated_at) PARTITION BY toYYYYMM(time) ORDER BY (area, time);

-- ONS live generation and load per subsystem. São Paulo is part of SECO.
CREATE TABLE IF NOT EXISTS sp_power_ons_balance (
    subsystem LowCardinality(String),             -- SECO (Southeast/Center-West), S, NE, N
    load_mw Float32,
    generation_mw Float32,
    hydro_mw Nullable(Float32),                   -- Not including Itaipu
    itaipu_mw Nullable(Float32),                  -- Itaipu dam (SECO only, 0 elsewhere)
    thermal_mw Nullable(Float32),
    wind_mw Nullable(Float32),
    nuclear_mw Nullable(Float32),
    solar_mw Nullable(Float32),
    import_mw Nullable(Float32),
    export_mw Nullable(Float32),
    time DateTime
) ENGINE = ReplacingMergeTree() PARTITION BY toYYYYMM(time) ORDER BY (subsystem, time);

-- ONS live flows between subsystems and neighboring countries, named as ONS publishes them.
CREATE TABLE IF NOT EXISTS sp_power_ons_interchange (
    name LowCardinality(String),                  -- sul_sudeste, sudeste_nordeste, argentina, ...
    flow_mw Float32,                              -- For a_b flows, positive = from a to b
    time DateTime
) ENGINE = ReplacingMergeTree() PARTITION BY toYYYYMM(time) ORDER BY (name, time);
