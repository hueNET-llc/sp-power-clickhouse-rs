//! Useall "Energy View" maps, used by most of São Paulo's rural electric cooperatives.
//! One request returns every current outage plus the customers served per municipality.
//! The tokens are the public ones from each cooperative's own map link.

use std::collections::HashMap;

use anyhow::{bail, Context, Result};
use reqwest::Client;
use serde_json::Value;

use super::{is_sp, Area, Event, Snapshot, Utility};
use crate::util::{count, get_json, name_or_unknown, parse_time};

const URL: &str = "https://apienergyview.useallcloud.com.br/dados";

pub async fn scrape(http: &Client, utility: Utility) -> Result<Snapshot> {
    let token = match utility {
        Utility::Cedrap => "7276d27a-d039-4356-9155-b9e4e07efb06",
        Utility::Cedri => "da199f4e-0dfe-46da-b7ac-c92d3b50cf5d",
        Utility::Cerim => "3916105e-2fe2-4098-a4bd-42bf05ddda10",
        Utility::Ceripa => "8b3226e7-c2f0-4b18-8ec9-97f2990c1f5f",
        Utility::Cermc => "c3bec5ed-0da2-45ac-81a7-9f2b74f9a865",
        Utility::Cernhe => "fc6c314e-839d-4265-883d-4d985708a12a",
        Utility::Cerpro => "721f425e-9ea8-4ec4-ad97-39dc5fb9ade2",
        Utility::Cerrp => "7978277a-9517-40b1-ae95-939baf58539f",
        Utility::Cervam => "b4964351-926d-4122-986c-da937ac5b872",
        Utility::Cetril => "f0213d80-0007-4144-b734-0c2ee2a010ab",
        _ => bail!("{} has no Energy View map", utility.code()),
    };
    parse(utility, &get_json(http, URL, &[("token", token)]).await?)
}

fn parse(utility: Utility, doc: &Value) -> Result<Snapshot> {
    let cities: Vec<Area> = doc["CidadesMapa"]
        .as_array()
        .context("no municipality list")?
        .iter()
        .map(|c| Area {
            name: name_or_unknown(&c["Municipio"]),
            ibge: count(&c["MunicipioIbge"]).unwrap_or(0),
            served: count(&c["QtdeTotalUc"]),
            ..Default::default()
        })
        .filter(|c| is_sp(c.ibge))
        .collect();
    let names: HashMap<u32, &str> = cities.iter().map(|c| (c.ibge, c.name.as_str())).collect();

    let events: Vec<Event> = doc["Ocorrencias"]
        .as_array()
        .context("no outage list")?
        .iter()
        .filter_map(|o| {
            let ibge = count(&o["MunicipioIbge"]).unwrap_or(0);
            // Tickets stay listed with 0 customers for days after the power is back
            let affected = count(&o["Consumidores"]).filter(|n| *n > 0)?;
            if ibge != 0 && !is_sp(ibge) {
                return None;
            }
            Some(Event {
                id: o["NumeroOcorrencia"].as_str().unwrap_or_default().to_string(),
                // The outage's own municipality name is sometimes a feeder or district name
                municipality: names
                    .get(&ibge)
                    .map_or_else(|| name_or_unknown(&o["Municipio"]), |n| n.to_string()),
                ibge,
                neighborhood: name_or_unknown(&o["Bairro"]),
                affected,
                planned: o["Tipo"].as_str().is_some_and(|t| t.trim().eq_ignore_ascii_case("programada")),
                etr: None,
            })
        })
        .collect();

    let mut snap = Snapshot::from_events(utility, &events);
    snap.total_served = Some(cities.iter().filter_map(|c| c.served).sum()).filter(|n| *n > 0);
    snap.source_time = parse_time(&doc["DataUltimaAtualizacao"]);
    // List every municipality, not just the ones with outages
    for city in cities {
        match snap.municipalities.iter_mut().find(|m| m.ibge == city.ibge) {
            Some(m) => m.served = city.served,
            None => snap.municipalities.push(city),
        }
    }
    Ok(snap)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn parses_outages_and_municipalities() {
        let doc = json!({
            "DataUltimaAtualizacao": "26/12/2026 02:05:48",
            "Ocorrencias": [
                {"NumeroOcorrencia": "1/26", "MunicipioIbge": 3540705, "Municipio": "RAMAL BOA VISTA (4)",
                 "Bairro": "Ramal", "Tipo": "Não Programada", "Consumidores": 9},
                {"NumeroOcorrencia": "2/26", "MunicipioIbge": 3540705, "Municipio": "Porto Ferreira",
                 "Bairro": "Centro", "Tipo": "Programada", "Consumidores": 5},
                {"NumeroOcorrencia": "3/26", "MunicipioIbge": 3540705, "Municipio": "Porto Ferreira",
                 "Bairro": "Centro", "Tipo": "Não Programada", "Consumidores": 0},
                {"NumeroOcorrencia": "4/26", "MunicipioIbge": 3106200, "Municipio": "Belo Horizonte",
                 "Bairro": "Centro", "Tipo": "Não Programada", "Consumidores": 7}],
            "CidadesMapa": [
                {"MunicipioIbge": 3540705, "Municipio": "Porto Ferreira", "QtdeTotalUc": 4191},
                {"MunicipioIbge": 3519709, "Municipio": "Ibiúna", "QtdeTotalUc": 100},
                {"MunicipioIbge": 3106200, "Municipio": "Belo Horizonte", "QtdeTotalUc": 50}]});
        let s = parse(Utility::Cervam, &doc).unwrap();
        assert_eq!((s.total_outages, s.total_affected, s.total_served), (2, 14, Some(4291)));
        assert_eq!((s.planned_outages, s.planned_affected), (Some(1), Some(5)));
        assert_eq!(s.source_time, Some(1_798_261_548));
        assert_eq!(s.municipalities.len(), 2);
        let m = &s.municipalities[0];
        assert_eq!((m.name.as_str(), m.affected, m.served), ("PORTO FERREIRA", 14, Some(4191)));
        assert_eq!((s.municipalities[1].name.as_str(), s.municipalities[1].affected), ("IBIUNA", 0));
        assert_eq!(s.neighborhoods.len(), 2);
        assert!(parse(Utility::Cervam, &json!({"erro": "x"})).is_err());
    }
}
