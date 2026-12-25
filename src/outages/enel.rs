//! Enel São Paulo's "ocorrências de falta de luz" page. The first request lists totals per
//! municipality, then each municipality's outages are fetched page by page.

use anyhow::{bail, Context, Result};
use reqwest::Client;
use serde_json::Value;
use tracing::warn;

use super::{Area, Event, Snapshot, Utility};
use crate::util::{count, get_json, name_or_unknown, parse_time};

const URL: &str = "https://www.enel.com.br/bin/enel/servlet/ocorrencias";
const SITE: (&str, &str) = ("site", "pt-saopaulo");
/// Larger values are rejected with HTTP 400
const PAGE_SIZE: &str = "100";
const MAX_PAGES: u32 = 200;

/// The feed has no IBGE codes. Names are as spelled by Enel (normalized).
const IBGE: [(&str, u32); 24] = [
    ("BARUERI", 3505708),
    ("CAJAMAR", 3509205),
    ("CARAPICUIBA", 3510609),
    ("COTIA", 3513009),
    ("DIADEMA", 3513801),
    ("EMBU", 3515004),
    ("EMBU-GUACU", 3515103),
    ("ITAPECERICA DA SERRA", 3522208),
    ("ITAPEVI", 3522505),
    ("JANDIRA", 3525003),
    ("JUQUITIBA", 3526209),
    ("MAUA", 3529401),
    ("OSASCO", 3534401),
    ("PIRAPORA DO BOM JESUS", 3539103),
    ("RIBEIRAO PIRES", 3543303),
    ("RIO GRANDE DA SERRA", 3544103),
    ("SANTANA DE PARNAIBA", 3547304),
    ("SANTO ANDRE", 3547809),
    ("SAO BERNARDO DO CAMPO", 3548708),
    ("SAO CAETANO DO SUL", 3548807),
    ("SAO LOURENCO DA SERRA", 3549953),
    ("SAO PAULO", 3550308),
    ("TABOAO DA SERRA", 3552809),
    ("VARGEM GRANDE", 3556453),
];

fn ibge(name: &str) -> u32 {
    IBGE.iter().find(|(n, _)| *n == name).map_or(0, |(_, c)| *c)
}

pub async fn scrape(http: &Client) -> Result<Snapshot> {
    let list = get_json(http, URL, &[SITE]).await?;
    let mut events = Vec::new();
    let mut complete = true;
    for town in list["data"].as_array().into_iter().flatten() {
        let Some(name) = town["municipio"].as_str() else { continue };
        if count(&town["totalItems"]).unwrap_or(0) == 0 {
            continue;
        }
        // The town's totals are already known, so only its details are lost on failure
        match fetch_town(http, name).await {
            Ok(e) => events.extend(e),
            Err(e) => {
                complete = false;
                warn!("Could not fetch {} outage details for {}: {:#}", Utility::EnelSp.code(), name, e);
            }
        }
    }
    build(&list, &events, complete)
}

async fn fetch_town(http: &Client, name: &str) -> Result<Vec<Event>> {
    let mut events: Vec<Event> = Vec::new();
    for page in 1..=MAX_PAGES {
        let page = page.to_string();
        let params = [SITE, ("municipio", name), ("page", page.as_str()), ("pageSize", PAGE_SIZE)];
        let doc = get_json(http, URL, &params).await?;
        for e in parse_events(&doc, name)? {
            // Outages shift between pages if the data refreshes mid-scrape
            if !events.iter().any(|x| x.id == e.id && x.neighborhood == e.neighborhood) {
                events.push(e);
            }
        }
        if doc["meta"]["hasNext"] != true {
            return Ok(events);
        }
    }
    bail!("more than {MAX_PAGES} pages")
}

fn parse_events(doc: &Value, town: &str) -> Result<Vec<Event>> {
    let municipality = crate::util::normalize_name(town);
    Ok(doc["data"]
        .as_array()
        .context("Enel response has no data")?
        .iter()
        .map(|o| Event {
            id: o["numeroOcorrencia"].as_str().unwrap_or_default().to_string(),
            ibge: ibge(&municipality),
            municipality: municipality.clone(),
            neighborhood: name_or_unknown(&o["bairro"]),
            affected: count(&o["totalAfetados"]).unwrap_or(0),
            planned: o["tipo"].as_str() == Some("Programado"),
            etr: parse_time(&o["previsao"]),
        })
        .collect())
}

fn build(list: &Value, events: &[Event], complete: bool) -> Result<Snapshot> {
    let mut snap = Snapshot::from_events(Utility::EnelSp, events);
    let mut towns: Vec<Area> = Vec::new();
    for t in list["data"].as_array().context("Enel response has no data")? {
        let name = name_or_unknown(&t["municipio"]);
        towns.push(Area {
            ibge: ibge(&name),
            outage_count: count(&t["totalItems"]).unwrap_or(0),
            affected: count(&t["clientesSemLuz"]).unwrap_or(0),
            served: count(&t["clientesTotais"]),
            etr: snap.municipalities.iter().find(|m| m.name == name).and_then(|m| m.etr),
            name,
            ..Default::default()
        });
    }
    if towns.is_empty() {
        bail!("Enel response has no municipalities");
    }
    snap.total_outages = towns.iter().map(|t| t.outage_count).sum();
    snap.total_affected = towns.iter().map(|t| t.affected).sum();
    snap.total_served = towns.iter().map(|t| t.served).sum();
    if !complete {
        snap.planned_outages = None;
        snap.planned_affected = None;
    }
    snap.source_time = parse_time(&list["meta"]["lastUpdate"]);
    snap.municipalities = towns;
    Ok(snap)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn totals_come_from_the_list() {
        let list = json!({"meta": {"lastUpdate": "25/12/2026 19:02:58"}, "data": [
            {"municipio": "Mauá", "totalItems": 2, "clientesTotais": 1000, "clientesSemLuz": 10},
            {"municipio": "São Lourenço Da Serra", "totalItems": 0, "clientesTotais": 500, "clientesSemLuz": 0}]});
        let page = json!({"data": [
            {"numeroOcorrencia": "1-1", "totalAfetados": 4, "bairro": "Centro", "previsao": "26/12/2026 02:05:48", "tipo": "Não Programado"},
            {"numeroOcorrencia": "2-1", "totalAfetados": 6, "bairro": "Centro", "previsao": null, "tipo": "Programado"}]});
        let events = parse_events(&page, "Mauá").unwrap();
        let s = build(&list, &events, true).unwrap();
        assert_eq!((s.total_outages, s.total_affected, s.total_served), (2, 10, Some(1500)));
        assert_eq!((s.planned_outages, s.planned_affected), (Some(1), Some(6)));
        assert_eq!((s.municipalities[0].ibge, s.municipalities[0].etr), (3529401, Some(1_798_261_548)));
        assert_eq!(s.municipalities[1].ibge, 3549953);
        assert_eq!((s.neighborhoods.len(), s.neighborhoods[0].affected), (1, 10));
        assert!(s.source_time.is_some());

        // Missing details keep the totals but not the planned split
        let s = build(&list, &[], false).unwrap();
        assert_eq!((s.total_affected, s.planned_outages), (10, None));
    }
}
