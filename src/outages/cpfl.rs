//! CPFL's "Monitoramento das interrupções do fornecimento" page. One JSON document
//! covers every CPFL utility: city -> neighborhood -> outages. It has no restoration times.

use anyhow::{bail, Context, Result};
use reqwest::Client;
use serde_json::Value;

use super::{is_sp, Area, Event, Snapshot, Utility};
use crate::util::{count, get_json, name_or_unknown};

const URL: &str = "https://www.cpfl.com.br/monitoramento-interrupcoes-fornecimento/dados";

pub async fn scrape(http: &Client, utilities: &[Utility]) -> Result<Vec<Result<Snapshot>>> {
    let doc = get_json(http, URL, &[]).await?;
    Ok(utilities.iter().map(|u| parse(&doc, *u)).collect())
}

/// Utility serving a city. RGE only operates in Rio Grande do Sul, but the feed assigns it
/// Vera Cruz/SP (mixed up with Vera Cruz/RS), which belongs to CPFL Paulista.
fn owner(city: &Value) -> Option<Utility> {
    match city["idDistribuidora"].as_str()? {
        "PAULISTA" | "RGE" => Some(Utility::CpflPaulista),
        "PIRATININGA" => Some(Utility::CpflPiratininga),
        "SANTA CRUZ" => Some(Utility::CpflSantaCruz),
        _ => None,
    }
}

fn parse(doc: &Value, utility: Utility) -> Result<Snapshot> {
    // codDistribuidora 0 ("Contexto Geral") contains every utility's cities
    let cities = doc["dados"]
        .as_array()
        .and_then(|d| d.iter().find(|x| x["distribuidora"]["codDistribuidora"] == 0))
        .and_then(|d| d["cidades"].as_array())
        .context("CPFL data has no general context cities")?;

    let mut events = Vec::new();
    let mut towns = Vec::new();
    for city in cities {
        let ibge = count(&city["codIbge"]).unwrap_or(0);
        if !is_sp(ibge) || owner(city) != Some(utility) {
            continue;
        }
        let municipality = name_or_unknown(&city["nome"]);
        for hood in city["bairros"].as_array().into_iter().flatten() {
            for e in hood["eventos"].as_array().into_iter().flatten() {
                events.push(Event {
                    id: e["numeroEvento"].as_str().unwrap_or_default().to_string(),
                    municipality: municipality.clone(),
                    ibge,
                    neighborhood: name_or_unknown(&hood["nome"]),
                    affected: count(&e["quantidadeClientes"]).unwrap_or(0),
                    planned: e["tipo"].as_str() == Some("Programado"),
                    etr: None,
                });
            }
        }
        towns.push(Area {
            name: municipality,
            ibge,
            served: count(&city["quantidadeClientesAtivos"]),
            ..Default::default()
        });
    }
    if towns.is_empty() {
        bail!("CPFL data has no {} cities", utility.code());
    }

    let mut snap = Snapshot::from_events(utility, &events);
    // List every town served, not just the ones with outages
    for town in &mut towns {
        if let Some(a) = snap.municipalities.iter().find(|a| a.ibge == town.ibge) {
            town.outage_count = a.outage_count;
            town.affected = a.affected;
        }
    }
    snap.total_served = towns.iter().map(|t| t.served).sum();
    snap.municipalities = towns;
    Ok(snap)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn city(nome: &str, ibge: u32, dist: &str, clients: u32, events: Value) -> Value {
        json!({"nome": nome, "codIbge": ibge, "idDistribuidora": dist, "quantidadeClientesAtivos": clients,
               "bairros": [{"nome": "CENTRO", "eventos": events}]})
    }

    #[test]
    fn splits_utilities_and_states() {
        let e = |id: &str, n: u32, tipo: &str| json!({"numeroEvento": id, "quantidadeClientes": n, "tipo": tipo});
        let doc = json!({"dados": [{"distribuidora": {"codDistribuidora": 0}, "cidades": [
            city("GARCA", 3516705, "PAULISTA", 100, json!([e("OS 1", 22, "Emergencial"), e("OS 2", 3, "Programado")])),
            city("BAURU", 3506003, "PAULISTA", 300, json!([])),
            city("VERA CRUZ", 3556602, "RGE", 50, json!([e("OS 1", 30, "Emergencial")])),
            city("VERA CRUZ", 4322707, "RGE", 70, json!([e("OS 9", 7, "Emergencial")])),
            city("OURINHOS", 3534708, "SANTA CRUZ", 40, json!([])),
            city("JACAREZINHO", 4111803, "SANTA CRUZ", 60, json!([e("OS 8", 5, "Emergencial")])),
        ]}]});
        let p = parse(&doc, Utility::CpflPaulista).unwrap();
        assert_eq!((p.total_outages, p.total_affected, p.total_served), (2, 55, Some(450)));
        assert_eq!((p.planned_outages, p.planned_affected), (Some(1), Some(3)));
        assert_eq!(p.municipalities.len(), 3);
        assert_eq!(p.municipalities[1].affected, 0);
        let sc = parse(&doc, Utility::CpflSantaCruz).unwrap();
        assert_eq!((sc.total_affected, sc.total_served), (0, Some(40)));
        // A utility vanishing from the feed is an error, not "no outages"
        assert!(parse(&doc, Utility::CpflPiratininga).is_err());
    }
}
