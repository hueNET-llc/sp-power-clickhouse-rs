//! ONS (Operador Nacional do Sistema Elétrico, Brazil's grid operator) statistics.
//!
//! | Table             | Source                 | Resolution | Contents                                     |
//! |-------------------|------------------------|------------|----------------------------------------------|
//! | ons_load          | cargaverificada        | 30 min     | Measured load of São Paulo state             |
//! | ons_load_forecast | cargaprogramada        | 30 min     | ONS's scheduled load, today and tomorrow     |
//! | ons_balance       | GetBalancoEnergetico   | live       | Generation by source and load per subsystem  |
//! | ons_interchange   | GetBalancoEnergetico   | live       | Flows between subsystems and countries       |
//!
//! ONS doesn't publish live generation per state, only per subsystem. São Paulo is part of
//! SECO (Southeast/Center-West).

use std::collections::HashMap;
use std::time::Duration;

use anyhow::{Context, Result};
use chrono::{TimeZone, Utc};
use chrono_tz::America::Sao_Paulo;
use reqwest::Client;
use serde_json::{json, Value};
use tokio::sync::{mpsc, watch};
use tracing::{debug, error, info};

use crate::clickhouse::Batch;
use crate::config::Config;
use crate::util::{get_json, now_ts, parse_time, sleep_or_shutdown};

const LOAD_BASE: &str = "https://apicarga.ons.org.br/prd";
const BALANCE_URL: &str = "https://tr.ons.org.br/Content/GetBalancoEnergetico/null";
const DAY: i64 = 86_400;

/// Balance document key -> subsystem code
const SUBSYSTEMS: [(&str, &str); 4] = [
    ("sudesteECentroOeste", "SECO"),
    ("sul", "S"),
    ("nordeste", "NE"),
    ("norte", "N"),
];

/// Date (São Paulo) of a unix timestamp, as the load API expects it
fn local_date(ts: i64) -> String {
    Utc.timestamp_opt(ts, 0)
        .single()
        .map(|d| d.with_timezone(&Sao_Paulo).format("%Y-%m-%d").to_string())
        .unwrap_or_default()
}

/// Rows with their (area, time) key and a value that changes whenever the row does
type Keyed = Vec<((String, i64), i64, Value)>;

fn parse_load(doc: &Value, now: i64) -> Result<Keyed> {
    Ok(doc
        .as_array()
        .context("ONS load response is not a list")?
        .iter()
        .filter_map(|r| {
            let area = r["cod_areacarga"].as_str()?.to_string();
            let time = parse_time(&r["din_referenciautc"])?;
            let updated = parse_time(&r["din_atualizacao"])?;
            let load = r["val_cargaglobal"].as_f64()?;
            // Intervals that haven't happened yet are already listed, with a load of 0
            if load <= 0.0 || time > now {
                return None;
            }
            let row = json!({
                "area": area,
                "load_mw": load,
                "distributed_generation_mw": r["val_cargammgd"].as_f64(),
                "time": time,
                "updated_at": updated,
            });
            Some(((area, time), updated, row))
        })
        .collect())
}

fn parse_forecast(doc: &Value, now: i64) -> Result<Keyed> {
    Ok(doc
        .as_array()
        .context("ONS forecast response is not a list")?
        .iter()
        .filter_map(|r| {
            let area = r["cod_areacarga"].as_str()?.to_string();
            let time = parse_time(&r["din_referenciautc"])?;
            let load = r["val_cargaglobalprogramada"].as_f64().filter(|l| *l > 0.0)?;
            let row = json!({"area": area, "load_mw": load, "time": time, "updated_at": now});
            Some(((area, time), load.to_bits() as i64, row))
        })
        .collect())
}

/// (balance rows, interchange rows, time)
fn parse_balance(doc: &Value) -> Result<(Vec<Value>, Vec<Value>, i64)> {
    let time = parse_time(&doc["Data"]).context("ONS balance has no time")?;
    let mut balance = Vec::new();
    for (key, code) in SUBSYSTEMS {
        let s = &doc[key];
        let g = &s["geracao"];
        let (Some(load), Some(total)) = (s["cargaVerificada"].as_f64(), g["total"].as_f64()) else {
            continue;
        };
        // Itaipu is reported apart from the other hydro plants, only for SECO
        let itaipu = ["itaipu50HzBrasil", "itaipu60Hz"].iter().filter_map(|k| g[*k].as_f64()).fold(0.0, |a, b| a + b);
        balance.push(json!({
            "subsystem": code,
            "load_mw": load,
            "generation_mw": total,
            "hydro_mw": g["hidraulica"].as_f64(),
            "itaipu_mw": itaipu,
            "thermal_mw": g["termica"].as_f64(),
            "wind_mw": g["eolica"].as_f64(),
            "nuclear_mw": g["nuclear"].as_f64(),
            "solar_mw": g["solar"].as_f64(),
            "import_mw": s["importacao"].as_f64(),
            "export_mw": s["exportacao"].as_f64(),
            "time": time,
        }));
    }
    let mut interchange = Vec::new();
    for group in ["intercambio", "internacional"] {
        for (name, mw) in doc[group].as_object().into_iter().flatten() {
            if let Some(mw) = mw.as_f64() {
                interchange.push(json!({"name": name, "flow_mw": mw, "time": time}));
            }
        }
    }
    Ok((balance, interchange, time))
}

pub struct Ons {
    http: Client,
    cfg: Config,
    tx: mpsc::Sender<Batch>,
    /// Row version already stored per (table, area, time). ONS revises past load, so rows
    /// are inserted again when they change (the tables are ReplacingMergeTrees).
    seen: HashMap<(&'static str, String, i64), i64>,
    /// Areas whose startup backfill succeeded
    backfilled: Vec<String>,
    last_balance: i64,
}

impl Ons {
    pub fn new(http: Client, cfg: Config, tx: mpsc::Sender<Batch>) -> Self {
        Self { http, cfg, tx, seen: HashMap::new(), backfilled: Vec::new(), last_balance: 0 }
    }

    async fn send(&self, table: &str, rows: Vec<Value>) -> Result<()> {
        if rows.is_empty() {
            debug!("ONS {}: nothing new", table);
            return Ok(());
        }
        debug!("ONS {}: {} new rows", table, rows.len());
        let batch = Batch { table: self.cfg.table(table), rows, what: format!("ONS {table}") };
        self.tx.send(batch).await.context("insert queue closed")
    }

    async fn emit_changed(&mut self, table: &'static str, rows: Keyed) -> Result<()> {
        let mut changed = Vec::new();
        for ((area, time), version, row) in rows {
            if self.seen.insert((table, area, time), version) != Some(version) {
                changed.push(row);
            }
        }
        self.send(table, changed).await
    }

    async fn fetch(&self, endpoint: &str, area: &str, from: i64, to: i64) -> Result<Value> {
        let (from, to) = (local_date(from), local_date(to));
        get_json(
            &self.http,
            &format!("{LOAD_BASE}/{endpoint}"),
            &[("dat_inicio", from.as_str()), ("dat_fim", to.as_str()), ("cod_areacarga", area)],
        )
        .await
    }

    async fn poll_load(&mut self, area: &str) -> Result<()> {
        let now = now_ts();
        // Always re-read yesterday to pick up revisions
        let done = self.backfilled.iter().any(|a| a == area);
        let backfill = if done { 0 } else { self.cfg.ons_backfill_hours * 3600 };
        let doc = self.fetch("cargaverificada", area, now - backfill.max(DAY), now).await?;
        self.emit_changed("ons_load", parse_load(&doc, now)?).await?;
        if !done {
            self.backfilled.push(area.to_string());
        }
        Ok(())
    }

    async fn poll_forecast(&mut self, area: &str) -> Result<()> {
        let now = now_ts();
        let doc = self.fetch("cargaprogramada", area, now, now + DAY).await?;
        self.emit_changed("ons_load_forecast", parse_forecast(&doc, now)?).await
    }

    async fn poll_balance(&mut self) -> Result<()> {
        let doc = get_json(&self.http, BALANCE_URL, &[]).await?;
        let (balance, interchange, time) = parse_balance(&doc)?;
        if time == self.last_balance {
            return Ok(());
        }
        self.send("ons_balance", balance).await?;
        self.send("ons_interchange", interchange).await?;
        self.last_balance = time;
        Ok(())
    }

    async fn poll(&mut self) {
        for area in self.cfg.ons_load_areas.clone() {
            if let Err(e) = self.poll_load(&area).await {
                error!("ONS {} load poll failed: {:#}", area, e);
            }
            if let Err(e) = self.poll_forecast(&area).await {
                error!("ONS {} load forecast poll failed: {:#}", area, e);
            }
        }
        if let Err(e) = self.poll_balance().await {
            error!("ONS balance poll failed: {:#}", e);
        }
        // Older rows are never fetched again
        let floor = now_ts() - 3 * DAY;
        self.seen.retain(|(_, _, time), _| *time >= floor);
    }

    pub async fn run(mut self, mut shutdown: watch::Receiver<bool>) {
        let interval = Duration::from_secs(self.cfg.ons_interval);
        info!(
            "Polling ONS grid data every {}s (load areas: [{}], backfill {}h)",
            interval.as_secs(),
            self.cfg.ons_load_areas.join(", "),
            self.cfg.ons_backfill_hours
        );
        loop {
            tokio::select! {
                _ = self.poll() => {}
                _ = shutdown.changed() => return,
            }
            if self.cfg.once || !sleep_or_shutdown(interval, &mut shutdown).await {
                return;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn dates_are_local() {
        // 2026-12-26T02:00:00Z is still the 25th in São Paulo
        assert_eq!(local_date(1_798_250_400), "2026-12-25");
    }

    #[test]
    fn load_skips_future_placeholders() {
        let row = |t: &str, mw: f64| {
            json!({"cod_areacarga": "SP", "din_atualizacao": "2026-12-25T03:21:53.840Z",
                   "din_referenciautc": t, "val_cargaglobal": mw, "val_cargammgd": 20.42})
        };
        let doc = json!([
            row("2026-12-24T03:30:00.000Z", 21233.787),
            row("2026-12-24T04:00:00.000Z", 0.0),
            row("2027-01-24T04:00:00.000Z", 500.0)
        ]);
        let rows = parse_load(&doc, 1_798_250_400).unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].2["load_mw"], 21233.787);
        assert!(parse_load(&json!({"message": "error"}), 0).is_err());
    }

    #[test]
    fn balance() {
        let doc = json!({"Data": "2026-12-25T19:06:00-03:00",
            "sudesteECentroOeste": {"geracao": {"total": 100.0, "hidraulica": 60.0, "itaipu50HzBrasil": 1.0, "itaipu60Hz": 2.0},
                                    "cargaVerificada": 120.0, "importacao": 20.0, "exportacao": 0.0},
            "internacional": {"uruguai": 0.5}, "intercambio": {"sul_sudeste": 20.0}});
        let (b, i, t) = parse_balance(&doc).unwrap();
        assert_eq!(t, 1_798_236_360);
        assert_eq!((b.len(), i.len()), (1, 2));
        assert_eq!((&b[0]["subsystem"], &b[0]["itaipu_mw"]), (&json!("SECO"), &json!(3.0)));
    }
}
