//! Minimal ClickHouse HTTP client plus the background insert queue.

use std::time::Duration;

use anyhow::{bail, Context, Result};
use reqwest::Client;
use serde_json::Value;
use tokio::sync::mpsc;
use tracing::{debug, error, info, warn};

#[derive(Clone)]
pub struct ClickHouse {
    http: Client,
    url: String,
    user: String,
    pass: String,
    db: String,
}

/// A set of rows destined for one table
#[derive(Debug)]
pub struct Batch {
    pub table: String,
    pub rows: Vec<Value>,
    /// Short human description used in logs (e.g. "ELEKTRO outages")
    pub what: String,
}

/// Table definitions, written for the default table prefix
const TABLES_SQL: &str = include_str!("../tables.sql");

/// `(table, CREATE TABLE statement)` for every table in tables.sql
fn table_statements(prefix: &str) -> Vec<(String, String)> {
    const HEAD: &str = "CREATE TABLE IF NOT EXISTS ";
    let sql: String = TABLES_SQL
        .lines()
        .map(|l| l.split("--").next().unwrap_or_default().trim_end())
        .collect::<Vec<_>>()
        .join("\n");
    sql.split(';')
        .filter_map(|stmt| {
            let (name, rest) = stmt.trim().strip_prefix(HEAD)?.split_once(' ')?;
            let table = format!("{prefix}{}", name.strip_prefix("sp_power_")?);
            let stmt = format!("{HEAD}{} {rest}", ident(&table));
            Some((table, stmt))
        })
        .collect()
}

fn ident(s: &str) -> String {
    format!("`{}`", s.replace('`', "\\`"))
}

impl ClickHouse {
    pub fn new(http: Client, url: &str, user: &str, pass: &str, db: &str) -> Self {
        Self {
            http,
            url: url.trim_end_matches('/').to_string(),
            user: user.to_string(),
            pass: pass.to_string(),
            db: db.to_string(),
        }
    }

    async fn post(&self, query: Option<&str>, body: String) -> Result<String> {
        let mut req = self
            .http
            .post(format!("{}/", self.url))
            .header("X-ClickHouse-User", &self.user)
            .header("X-ClickHouse-Key", &self.pass)
            .query(&[("database", self.db.as_str())]);
        if let Some(q) = query {
            req = req.query(&[("query", q)]);
        }
        let resp = req.body(body).send().await.context("ClickHouse request failed")?;
        let status = resp.status();
        let text = resp.text().await.unwrap_or_default();
        if !status.is_success() {
            bail!("ClickHouse returned HTTP {}: {}", status, text.trim());
        }
        Ok(text)
    }

    /// Create any missing tables. Failures are only logged: the tables may already exist
    /// and the user may not be allowed to create them.
    pub async fn create_tables(&self, prefix: &str) {
        for (table, stmt) in table_statements(prefix) {
            match self.post(None, stmt).await {
                Ok(_) => debug!("Table {} is ready", table),
                Err(e) => warn!("Could not create table {}, continuing anyway: {:#}", table, e),
            }
        }
    }

    /// Insert rows with JSONEachRow
    pub async fn insert(&self, table: &str, rows: &[Value]) -> Result<()> {
        if rows.is_empty() {
            return Ok(());
        }
        let mut body = String::with_capacity(rows.len() * 256);
        for row in rows {
            body.push_str(&row.to_string());
            body.push('\n');
        }
        let q = format!(
            "INSERT INTO {}.{} FORMAT JSONEachRow",
            ident(&self.db),
            ident(table)
        );
        self.post(Some(&q), body).await.map(|_| ())
    }
}

/// Drains the batch queue into ClickHouse, retrying each batch until it succeeds
/// With `ch == None` (dry run) rows are printed instead.
/// Returns once every sender is dropped and the queue is empty.
pub async fn run_inserter(ch: Option<ClickHouse>, mut rx: mpsc::Receiver<Batch>) {
    while let Some(batch) = rx.recv().await {
        let Some(ch) = &ch else {
            info!("[dry-run] {} -> {} ({} rows)", batch.what, batch.table, batch.rows.len());
            for row in &batch.rows {
                println!("{}", row);
            }
            continue;
        };
        let mut delay = Duration::from_secs(2);
        let mut attempt = 1;
        loop {
            match ch.insert(&batch.table, &batch.rows).await {
                Ok(()) => {
                    debug!(
                        "Inserted {} rows into {} ({})",
                        batch.rows.len(),
                        batch.table,
                        batch.what
                    );
                    break;
                }
                Err(e) => {
                    if attempt == 1 {
                        error!("Insert of {} into {} failed: {:#}", batch.what, batch.table, e);
                    } else {
                        warn!(
                            "Insert of {} into {} failed (attempt {}): {:#}",
                            batch.what, batch.table, attempt, e
                        );
                    }
                    tokio::time::sleep(delay).await;
                    delay = (delay * 2).min(Duration::from_secs(60));
                    attempt += 1;
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn every_table_gets_a_statement() {
        let t = table_statements("x_");
        let names: Vec<_> = t.iter().map(|(n, _)| n.as_str()).collect();
        assert_eq!(
            names,
            ["x_outages", "x_ons_load", "x_ons_load_forecast", "x_ons_balance", "x_ons_interchange"]
        );
        for (name, stmt) in &t {
            assert!(stmt.starts_with(&format!("CREATE TABLE IF NOT EXISTS `{name}` (")));
            assert!(stmt.contains("ENGINE = ") && !stmt.contains("--") && !stmt.contains("sp_power_"));
        }
    }
}
