# [sp-power-clickhouse-rs](https://github.com/hueNET-llc/sp-power-clickhouse-rs)
[![GitHub Workflow Status](https://img.shields.io/github/actions/workflow/status/huenet-llc/sp-power-clickhouse-rs/master.yml?branch=master)](https://github.com/hueNET-llc/sp-power-clickhouse-rs/actions/workflows/master.yml)
[![Docker Image Version (latest by date)](https://img.shields.io/docker/v/rafaelwastaken/sp-power-clickhouse-rs)](https://hub.docker.com/r/rafaelwastaken/sp-power-clickhouse-rs)

A São Paulo (Brazil) power outages and ONS grid stats to ClickHouse exporter

## Requirements
Rust requirements are listed in `Cargo.toml`. Tables are listed in [`tables.sql`](tables.sql) and are created on startup if they don't exist, which needs the `CREATE TABLE` permission. If creating them fails, a warning is logged and the exporter starts anyway.

## Utilities
Outages are scraped from each utility's public outage map. Only municipalities in the state of São Paulo are exported.

| Code               | Utility            | Customers served | Restoration times | Notes |
|--------------------|--------------------|------------------|-------------------|-------|
| `CPFL_PAULISTA`    | CPFL Paulista      | Per municipality | No                | |
| `CPFL_PIRATININGA` | CPFL Piratininga   | Per municipality | No                | |
| `CPFL_SANTACRUZ`   | CPFL Santa Cruz    | Per municipality | No                | Minas Gerais and Paraná towns are excluded |
| `ENEL_SP`          | Enel São Paulo     | Per municipality | Yes               | |
| `EDP_SP`           | EDP São Paulo      | No               | Yes               | |
| `ELEKTRO`          | Neoenergia Elektro | Total only       | When published    | Mato Grosso do Sul outages are excluded, but the customers served total includes them |
| `CEDRAP`           | CEDRAP             | Per municipality | No                | Rural cooperative |
| `CEDRI`            | CEDRI              | Per municipality | No                | Rural cooperative |
| `CERIM`            | CERIM              | Per municipality | No                | Rural cooperative |
| `CERIPA`           | CERIPA             | Per municipality | No                | Rural cooperative |
| `CERMC`            | CERMC              | Per municipality | No                | Rural cooperative |
| `CERNHE`           | CERNHE             | Per municipality | No                | Rural cooperative |
| `CERPRO`           | CERPRO             | Per municipality | No                | Rural cooperative |
| `CERRP`            | CERRP              | Per municipality | No                | Its map has been stuck on 2026-12-16 data, check `source_time` |
| `CERVAM`           | CERVAM             | Per municipality | No                | Rural cooperative |
| `CETRIL`           | CETRIL             | Per municipality | No                | Rural cooperative |

#### Notes
- Energisa Sul-Sudeste (Presidente Prudente, Assis, etc.) is not included, its outage API is behind bot protection
- The CEMIRIM and CERIS cooperatives are not included, no public outage data was found for them
- Municipality and neighborhood names are exported in uppercase without accents, so they match between utilities
- `EDP_SP` and `ELEKTRO` only list municipalities with outages, the others always list every municipality. Neighborhoods are only listed when they have outages
- Totals include planned outages, which are also counted separately in `planned_outage_count` and `planned_affected_count`

## ONS Grid Stats
Grid stats are fetched from [ONS](https://www.ons.org.br), the national grid operator.

| Table                        | Interval | Description |
|------------------------------|----------|-------------|
| `sp_power_ons_load`          | 30 min   | Measured load (demand) of the state of São Paulo |
| `sp_power_ons_load_forecast` | 30 min   | Scheduled load for today and tomorrow |
| `sp_power_ons_balance`       | Live     | Load and generation by source for each subsystem. São Paulo is part of `SECO` (Southeast/Center-West) |
| `sp_power_ons_interchange`   | Live     | Flows between subsystems and neighboring countries |

#### Notes
- ONS doesn't publish live generation per state, only per subsystem
- `ons_load` and `ons_load_forecast` times are the end of each half hour
- ONS revises past load, so use `FINAL` to only get the latest revision
- Load is backfilled on startup (up to `ONS_BACKFILL_HOURS`)

## Environment Variables
Application and database configuration

| Name                  | Type | Required | Default | Description                                              |
|-----------------------|------|----------|---------|----------------------------------------------------------|
| `LOG_LEVEL`           | `str`  | No     | INFO | Logging level (DEBUG, INFO, WARNING, ERROR)                 |
| `REQUEST_TIMEOUT`     | `int`  | No     | 60   | HTTP request timeout (in seconds)                           |
| `UTILITIES`           | `str`  | No     | All of the above | Comma-separated list of utilities to scrape |
| `OUTAGE_SCRAPE_INTERVAL` | `int` | No   | 300  | Interval (in seconds) between scraping outages, >= 60 seconds |
| `ONS_ENABLED`         | `bool` | No     | true | Enable fetching ONS grid stats                              |
| `ONS_SCRAPE_INTERVAL` | `int`  | No     | 300  | Interval (in seconds) between fetching ONS stats, >= 60 seconds |
| `ONS_LOAD_AREAS`      | `str`  | No     | SP   | Comma-separated list of ONS load areas (e.g. `SP,SECO`)     |
| `ONS_BACKFILL_HOURS`  | `int`  | No     | 24   | Hours of ONS load to backfill on startup, <= 2160           |
| `CLICKHOUSE_URL`      | `str`  | Yes    |      | ClickHouse URL                                              |
| `CLICKHOUSE_USERNAME` | `str`  | No     | default | ClickHouse login username                                |
| `CLICKHOUSE_PASSWORD` | `str`  | No     |      | ClickHouse login password                                   |
| `CLICKHOUSE_DATABASE` | `str`  | No     | default | ClickHouse database name                                 |
| `CLICKHOUSE_TABLE_PREFIX` | `str` | No  | sp_power_ | ClickHouse table name prefix                           |
| `CLICKHOUSE_QUEUE_LIMIT` | `int` | No   | 100  | Max number of data waiting to be inserted to ClickHouse     |

#### Notes
- `CLICKHOUSE_USER`, `CLICKHOUSE_PASS` and `CLICKHOUSE_DB` are also accepted
- `--dry-run` prints data instead of inserting it to ClickHouse (`CLICKHOUSE_URL` is not required)
- `--once` scrapes everything once and exits

## Example Configuration

`Docker`
```bash
docker run -d \
    --restart "unless-stopped" \
    --name "sp-power" \
    -e TZ="America/Sao_Paulo" \
    -e CLICKHOUSE_URL="http://10.0.0.1:8123" \
    -e CLICKHOUSE_USERNAME="exporter" \
    -e CLICKHOUSE_PASSWORD="hunter2" \
    -e CLICKHOUSE_DATABASE="metrics" \
    rafaelwastaken/sp-power-clickhouse-rs:latest
```

## Example Queries

Customers without power per utility
```sql
SELECT time, utility, total_affected_count
FROM sp_power_outages
WHERE $__timeFilter(time)
ORDER BY time
```

Customers without power in a city
```sql
SELECT time, utility, m.affected_count, m.served_count, m.etr_time
FROM sp_power_outages
ARRAY JOIN municipality AS m
WHERE m.name = 'CAMPINAS' AND $__timeFilter(time)
ORDER BY time
```

Neighborhoods without power (latest)
```sql
SELECT utility, n.municipality_name AS city, n.name AS neighborhood, n.affected_count AS affected, n.etr_time
FROM sp_power_outages
ARRAY JOIN neighborhood AS n
WHERE (utility, time) IN (SELECT utility, max(time) FROM sp_power_outages GROUP BY utility)
ORDER BY affected DESC
```

São Paulo load compared to the forecast
```sql
SELECT time, l.load_mw AS load_mw, f.load_mw AS forecast_mw
FROM (SELECT * FROM sp_power_ons_load FINAL) AS l
INNER JOIN (SELECT * FROM sp_power_ons_load_forecast FINAL) AS f USING (area, time)
WHERE area = 'SP' AND $__timeFilter(time)
ORDER BY time
```

Southeast/Center-West generation by source
```sql
SELECT time, hydro_mw, itaipu_mw, thermal_mw, wind_mw, nuclear_mw, solar_mw
FROM sp_power_ons_balance FINAL
WHERE subsystem = 'SECO' AND $__timeFilter(time)
ORDER BY time
```

## Troubleshooting
- These are undocumented website APIs, so they can change without notice. URLs are at the top of each file in [`src/outages`](src/outages)
- If a utility's numbers stop changing, compare `source_time` (when the utility last refreshed its data) with `time` (not available for CPFL)
