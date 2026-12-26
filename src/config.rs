use clap::{ArgAction, Parser};

/// São Paulo (Brazil) electric utility outage + ONS grid statistics exporter for ClickHouse.
///
/// Every option can be set with the environment variable shown next to it.
#[derive(Parser, Debug, Clone)]
#[command(version, about)]
pub struct Config {
    /// ClickHouse HTTP URL (e.g. http://10.0.0.1:8123). Not required with --dry-run.
    #[arg(long, env = "CLICKHOUSE_URL")]
    pub clickhouse_url: Option<String>,

    /// ClickHouse username (CLICKHOUSE_USERNAME is also accepted)
    #[arg(long, env = "CLICKHOUSE_USER", default_value = "default")]
    pub clickhouse_user: String,

    /// ClickHouse password (CLICKHOUSE_PASSWORD is also accepted)
    #[arg(long, env = "CLICKHOUSE_PASS", default_value = "", hide_env_values = true)]
    pub clickhouse_pass: String,

    /// ClickHouse database (CLICKHOUSE_DATABASE is also accepted)
    #[arg(long, env = "CLICKHOUSE_DB", default_value = "default")]
    pub clickhouse_db: String,

    /// Prefix for every table name (outages, ons_load, ...)
    #[arg(long, env = "CLICKHOUSE_TABLE_PREFIX", default_value = "sp_power_")]
    pub table_prefix: String,

    /// Max number of insert batches waiting for ClickHouse before scrapers block
    #[arg(long, env = "CLICKHOUSE_QUEUE_LIMIT", default_value_t = 100)]
    pub queue_limit: usize,

    /// Comma-separated utilities to scrape (empty = none)
    #[arg(
        long,
        env = "UTILITIES",
        value_delimiter = ',',
        default_value = "CPFL_PAULISTA,CPFL_PIRATININGA,CPFL_SANTACRUZ,ENEL_SP,EDP_SP,ELEKTRO,CEDRAP,CEDRI,CERIM,CERIPA,CERMC,CERNHE,CERPRO,CERRP,CERVAM,CETRIL"
    )]
    pub utilities: Vec<String>,

    /// Seconds between utility outage scrapes (minimum 60)
    #[arg(long, env = "OUTAGE_SCRAPE_INTERVAL", default_value_t = 300)]
    pub outage_interval: u64,

    /// Fetch ONS (national grid operator) statistics
    #[arg(long, env = "ONS_ENABLED", default_value_t = true, action = ArgAction::Set)]
    pub ons_enabled: bool,

    /// Seconds between ONS polls (minimum 60)
    #[arg(long, env = "ONS_SCRAPE_INTERVAL", default_value_t = 300)]
    pub ons_interval: u64,

    /// Comma-separated ONS load areas (SP = São Paulo, SECO = Southeast/Center-West subsystem)
    #[arg(long, env = "ONS_LOAD_AREAS", value_delimiter = ',', default_value = "SP")]
    pub ons_load_areas: Vec<String>,

    /// Hours of ONS load backfilled on startup (maximum 2160)
    #[arg(long, env = "ONS_BACKFILL_HOURS", default_value_t = 24)]
    pub ons_backfill_hours: i64,

    /// HTTP request timeout in seconds
    #[arg(long, env = "REQUEST_TIMEOUT", default_value_t = 60)]
    pub request_timeout: u64,

    /// Log level: DEBUG, INFO, WARNING, ERROR (or 10/20/30/40). RUST_LOG overrides it.
    #[arg(long, env = "LOG_LEVEL", default_value = "INFO")]
    pub log_level: String,

    /// Print rows as JSON to stdout instead of inserting into ClickHouse
    #[arg(long)]
    pub dry_run: bool,

    /// Run every enabled scraper once, flush inserts and exit
    #[arg(long)]
    pub once: bool,
}

fn clean_list(items: &[String]) -> Vec<String> {
    items
        .iter()
        .map(|u| u.trim().to_uppercase())
        .filter(|u| !u.is_empty())
        .collect()
}

impl Config {
    pub fn load() -> Self {
        // Also accept the long-form variable names (CLICKHOUSE_USERNAME, ...)
        for (alias, canonical) in [
            ("CLICKHOUSE_USERNAME", "CLICKHOUSE_USER"),
            ("CLICKHOUSE_PASSWORD", "CLICKHOUSE_PASS"),
            ("CLICKHOUSE_DATABASE", "CLICKHOUSE_DB"),
        ] {
            if std::env::var_os(canonical).is_none() {
                if let Some(v) = std::env::var_os(alias) {
                    std::env::set_var(canonical, v);
                }
            }
        }
        let mut cfg = Config::parse();
        cfg.outage_interval = cfg.outage_interval.max(60);
        cfg.ons_interval = cfg.ons_interval.max(60);
        cfg.ons_backfill_hours = cfg.ons_backfill_hours.clamp(0, 2160);
        cfg.utilities = clean_list(&cfg.utilities);
        cfg.ons_load_areas = clean_list(&cfg.ons_load_areas);
        cfg
    }

    pub fn table(&self, name: &str) -> String {
        format!("{}{}", self.table_prefix, name)
    }

    /// Map LOG_LEVEL (Python-style names or numbers) to a tracing filter directive
    pub fn tracing_level(&self) -> &'static str {
        match self.log_level.trim().to_uppercase().as_str() {
            "TRACE" | "5" => "trace",
            "DEBUG" | "10" => "debug",
            "WARNING" | "WARN" | "30" => "warn",
            "ERROR" | "CRITICAL" | "40" | "50" => "error",
            _ => "info",
        }
    }
}
