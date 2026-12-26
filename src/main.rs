mod clickhouse;
mod config;
mod ons;
mod outages;
mod util;

use std::io::IsTerminal;
use std::time::Duration;

use anyhow::{bail, Result};
use tokio::sync::{mpsc, watch};
use tokio::task::JoinSet;
use tracing::{error, info, warn};
use tracing_subscriber::EnvFilter;

use crate::clickhouse::ClickHouse;
use crate::config::Config;
use crate::outages::{Source, Utility};

async fn wait_for_shutdown() {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{signal, SignalKind};
        let mut term = signal(SignalKind::terminate()).expect("SIGTERM handler");
        tokio::select! {
            _ = term.recv() => {}
            _ = tokio::signal::ctrl_c() => {}
        }
    }
    #[cfg(not(unix))]
    {
        let _ = tokio::signal::ctrl_c().await;
    }
}

#[tokio::main]
async fn main() -> Result<()> {
    let cfg = Config::load();

    let filter = EnvFilter::try_from_default_env()
        .unwrap_or_else(|_| EnvFilter::new(format!("sp_power_clickhouse_rs={}", cfg.tracing_level())));
    tracing_subscriber::fmt()
        .with_env_filter(filter)
        .with_writer(std::io::stderr)
        .with_ansi(std::io::stderr().is_terminal())
        .init();

    let mut utilities = Vec::new();
    for name in &cfg.utilities {
        match Utility::parse(name) {
            Some(u) if !utilities.contains(&u) => utilities.push(u),
            Some(_) => {}
            None => bail!("Unknown utility {name:?} in UTILITIES (valid: {})", Utility::codes()),
        }
    }
    if utilities.is_empty() && !cfg.ons_enabled {
        bail!("Nothing to do: UTILITIES is empty and ONS_ENABLED=false");
    }

    let http = reqwest::Client::builder()
        .user_agent(util::USER_AGENT)
        .timeout(Duration::from_secs(cfg.request_timeout))
        .build()?;

    let ch = if cfg.dry_run {
        None
    } else {
        let Some(url) = cfg.clickhouse_url.as_deref() else {
            bail!("CLICKHOUSE_URL is required (or pass --dry-run)");
        };
        Some(ClickHouse::new(
            http.clone(),
            url,
            &cfg.clickhouse_user,
            &cfg.clickhouse_pass,
            &cfg.clickhouse_db,
        ))
    };

    info!(
        "Starting sp-power-clickhouse-rs {} (utilities: [{}], ONS: {}, {})",
        env!("CARGO_PKG_VERSION"),
        utilities.iter().map(|u| u.code()).collect::<Vec<_>>().join(", "),
        if cfg.ons_enabled { "on" } else { "off" },
        if cfg.dry_run { "dry run".to_string() } else { format!("database {}", cfg.clickhouse_db) },
    );

    if let Some(ch) = &ch {
        ch.create_tables(&cfg.table_prefix).await;
    }

    let (tx, rx) = mpsc::channel(cfg.queue_limit.max(1));
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let inserter = tokio::spawn(clickhouse::run_inserter(ch, rx));

    let mut tasks = JoinSet::new();
    for (i, source) in Source::group(&utilities).into_iter().enumerate() {
        let (http, cfg, tx, mut sd) = (http.clone(), cfg.clone(), tx.clone(), shutdown_rx.clone());
        tasks.spawn(async move {
            // Stagger start-up so the outage maps aren't all hit at the same instant
            if util::sleep_or_shutdown(Duration::from_secs(i as u64 * 2), &mut sd).await {
                outages::run(source, http, cfg, tx, sd).await;
            }
        });
    }
    if cfg.ons_enabled {
        let ons = ons::Ons::new(http.clone(), cfg.clone(), tx.clone());
        tasks.spawn(ons.run(shutdown_rx.clone()));
    }
    // Only the scrapers hold senders now: the inserter exits once they all stop
    drop(tx);

    if cfg.once {
        while tasks.join_next().await.is_some() {}
    } else {
        tokio::select! {
            _ = wait_for_shutdown() => info!("Shutdown requested, stopping scrapers..."),
            _ = async { while tasks.join_next().await.is_some() {} } => warn!("All scrapers stopped"),
        }
        let _ = shutdown_tx.send(true);
        if tokio::time::timeout(Duration::from_secs(5), async {
            while tasks.join_next().await.is_some() {}
        })
        .await
        .is_err()
        {
            warn!("Scrapers did not stop in time, aborting them");
            tasks.abort_all();
            while tasks.join_next().await.is_some() {}
        }
    }

    // Flush whatever is still queued
    match tokio::time::timeout(Duration::from_secs(20), inserter).await {
        Ok(_) => info!("Exiting"),
        Err(_) => error!("Timed out flushing queued inserts to ClickHouse"),
    }
    Ok(())
}
