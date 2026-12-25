//! Kaffa SRT ("Sistema de Registro de Interrupções") maps, used by Neoenergia Elektro and
//! EDP São Paulo. Every current outage is listed by `/ocorrencias`.

use anyhow::{bail, Context, Result};
use reqwest::Client;
use serde_json::Value;
use tracing::warn;

use super::{is_sp, Event, Snapshot, Utility};
use crate::util::{count, get_json, name_or_unknown, parse_time};

const API_BASE: &str = "https://api.srt.kaffa.cloud";
const PAGE_SIZE: &str = "1000";
const MAX_PAGES: u32 = 100;

pub async fn scrape(http: &Client, utility: Utility) -> Result<Snapshot> {
    let tenant = match utility {
        Utility::EdpSp => "edpsp",
        Utility::Elektro => "elektro",
        _ => bail!("{} has no Kaffa map", utility.code()),
    };
    let base = format!("{API_BASE}/{tenant}/api");

    let mut events: Vec<Event> = Vec::new();
    let mut page = 1;
    loop {
        let p = page.to_string();
        let doc = get_json(
            http,
            &format!("{base}/ocorrencias"),
            &[("limit", PAGE_SIZE), ("page", p.as_str())],
        )
        .await?;
        for e in parse(&doc)? {
            // Outages shift between pages if the data refreshes mid-scrape
            if page == 1 || !events.iter().any(|x| x.id == e.id) {
                events.push(e);
            }
        }
        if page >= count(&doc["totalPages"]).unwrap_or(1) {
            break;
        }
        page += 1;
        if page > MAX_PAGES {
            bail!("more than {MAX_PAGES} pages of outages");
        }
    }

    let mut snap = Snapshot::from_events(utility, &events);
    // Optional extras: don't lose the outages over them
    match get_json(http, &format!("{base}/dashboard/resumo"), &[]).await {
        // EDP reports 0 customers served
        Ok(d) => snap.total_served = count(&d["total_consumidores"]).filter(|n| *n > 0),
        Err(e) => warn!("Could not fetch {} customers served: {:#}", utility.code(), e),
    }
    match get_json(http, &format!("{base}/indicadores/ultima-sync"), &[]).await {
        Ok(d) => snap.source_time = parse_time(&d["ultimaSync"]),
        Err(e) => warn!("Could not fetch {} last update time: {:#}", utility.code(), e),
    }
    Ok(snap)
}

fn parse(doc: &Value) -> Result<Vec<Event>> {
    Ok(doc["data"]
        .as_array()
        .context("outage list has no data")?
        .iter()
        .filter_map(|o| {
            let ibge = count(&o["municipioIbgeId"]).unwrap_or(0);
            // Keep outages without a municipality: they are nearly always in SP
            if ibge != 0 && !is_sp(ibge) {
                return None;
            }
            Some(Event {
                id: o["id"].as_str().unwrap_or_default().to_string(),
                municipality: name_or_unknown(&o["municipio"]),
                ibge,
                neighborhood: name_or_unknown(&o["bairro"]),
                affected: count(&o["ucAfetadas"]).unwrap_or(0),
                planned: o["tipo"].as_str() == Some("programada"),
                etr: parse_time(&o["previsao"]),
            })
        })
        .collect())
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn drops_other_states() {
        let doc = json!({"data": [
            {"id": "a", "tipo": "nao_programada", "bairro": "PIEDADE", "municipio": "CAÇAPAVA",
             "municipioIbgeId": "3508504", "previsao": "2026-12-26T02:05:48", "ucAfetadas": 191},
            {"id": "b", "tipo": "programada", "bairro": "", "municipio": "TRES LAGOAS",
             "municipioIbgeId": "5008305", "previsao": null, "ucAfetadas": 9},
            {"id": "c", "tipo": "programada", "bairro": "", "municipio": null,
             "municipioIbgeId": null, "previsao": null, "ucAfetadas": 2}]});
        let e = parse(&doc).unwrap();
        assert_eq!(e.len(), 2);
        assert_eq!((e[0].municipality.as_str(), e[0].ibge, e[0].affected), ("CACAPAVA", 3508504, 191));
        assert_eq!(e[0].etr, Some(1_798_261_548));
        assert!(e[1].planned && e[1].municipality == "UNKNOWN" && e[1].neighborhood == "UNKNOWN");
        assert!(parse(&json!({"error": "x"})).is_err());
    }
}
