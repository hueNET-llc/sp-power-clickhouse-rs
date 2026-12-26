//! Electric utility outage scrapers. Each utility is normalized into a [`Snapshot`]
//! (utility totals + per-municipality + per-neighborhood stats) and stored as one row
//! per scrape in the `{prefix}outages` table.
//!
//! ANEEL (the federal regulator) requires distributors to publish the customers affected
//! per neighborhood (REN 1.137/2025), which is what these scrapers read.

mod cpfl;
mod enel;
mod energyview;
mod kaffa;

use std::collections::{HashMap, HashSet};
use std::time::Duration;

use anyhow::Result;
use reqwest::Client;
use serde_json::{json, Value};
use tokio::sync::{mpsc, watch};
use tracing::{debug, error, info};

use crate::clickhouse::Batch;
use crate::config::Config;
use crate::util::{now_ts, percent, sleep_or_shutdown};

/// IBGE codes start with the state: 35 = São Paulo
pub(crate) fn is_sp(ibge: u32) -> bool {
    ibge / 100_000 == 35
}

/// The part of one outage that falls in one neighborhood. An outage spanning several
/// neighborhoods is represented by several events sharing the same `id`.
#[derive(Debug, Clone, Default)]
pub struct Event {
    pub id: String,
    pub municipality: String,
    /// 0 if unknown
    pub ibge: u32,
    pub neighborhood: String,
    pub affected: u32,
    /// Scheduled maintenance rather than a fault
    pub planned: bool,
    /// Estimated time of restoration (unix seconds)
    pub etr: Option<i64>,
}

/// Outage stats for one municipality or neighborhood
#[derive(Debug, Clone, Default)]
pub struct Area {
    pub name: String,
    /// Parent municipality (neighborhoods only)
    pub municipality: String,
    /// IBGE municipality code, 0 if unknown
    pub ibge: u32,
    pub outage_count: u32,
    pub affected: u32,
    pub served: Option<u32>,
    pub etr: Option<i64>,
}

/// One scrape of one utility's São Paulo service territory
#[derive(Debug, Clone)]
pub struct Snapshot {
    pub utility: &'static str,
    pub total_outages: u32,
    pub total_affected: u32,
    /// None if the source couldn't provide every outage's details
    pub planned_outages: Option<u32>,
    pub planned_affected: Option<u32>,
    pub total_served: Option<u32>,
    pub municipalities: Vec<Area>,
    pub neighborhoods: Vec<Area>,
    /// When the utility last refreshed the data
    pub source_time: Option<i64>,
    pub time: i64,
}

fn distinct_ids<'a>(events: impl Iterator<Item = &'a Event>) -> u32 {
    events.map(|e| e.id.as_str()).collect::<HashSet<_>>().len() as u32
}

/// Group events into areas, preserving first-seen order
fn aggregate<'a, K: std::hash::Hash + Eq + Clone>(
    events: &'a [Event],
    key: impl Fn(&'a Event) -> K,
    area: impl Fn(&'a Event) -> Area,
) -> Vec<Area> {
    let mut order: Vec<K> = Vec::new();
    let mut groups: HashMap<K, Vec<&Event>> = HashMap::new();
    for e in events {
        let k = key(e);
        groups
            .entry(k.clone())
            .or_insert_with(|| {
                order.push(k);
                Vec::new()
            })
            .push(e);
    }
    order
        .iter()
        .map(|k| {
            let members = &groups[k];
            Area {
                outage_count: distinct_ids(members.iter().copied()),
                affected: members.iter().map(|e| e.affected).sum(),
                // Area is restored when its last outage is
                etr: members.iter().filter_map(|e| e.etr).max(),
                ..area(members[0])
            }
        })
        .collect()
}

impl Snapshot {
    pub fn from_events(utility: Utility, events: &[Event]) -> Self {
        let planned = || events.iter().filter(|e| e.planned);
        Self {
            utility: utility.code(),
            total_outages: distinct_ids(events.iter()),
            total_affected: events.iter().map(|e| e.affected).sum(),
            planned_outages: Some(distinct_ids(planned())),
            planned_affected: Some(planned().map(|e| e.affected).sum()),
            total_served: None,
            municipalities: aggregate(
                events,
                |e| e.municipality.as_str(),
                |e| Area { name: e.municipality.clone(), ibge: e.ibge, ..Default::default() },
            ),
            neighborhoods: aggregate(
                events,
                |e| (e.municipality.as_str(), e.neighborhood.as_str()),
                |e| Area {
                    name: e.neighborhood.clone(),
                    municipality: e.municipality.clone(),
                    ibge: e.ibge,
                    ..Default::default()
                },
            ),
            source_time: None,
            time: 0,
        }
    }

    /// JSONEachRow row for the `outages` table (Nested columns use dotted keys)
    pub fn to_row(&self) -> Value {
        let m = &self.municipalities;
        let n = &self.neighborhoods;
        json!({
            "utility": self.utility,
            "total_outage_count": self.total_outages,
            "total_affected_count": self.total_affected,
            "planned_outage_count": self.planned_outages,
            "planned_affected_count": self.planned_affected,
            "total_served_count": self.total_served,
            "total_affected_percent": percent(self.total_affected, self.total_served),
            "municipality.name": m.iter().map(|a| &a.name).collect::<Vec<_>>(),
            "municipality.ibge_code": m.iter().map(|a| a.ibge).collect::<Vec<_>>(),
            "municipality.outage_count": m.iter().map(|a| a.outage_count).collect::<Vec<_>>(),
            "municipality.affected_count": m.iter().map(|a| a.affected).collect::<Vec<_>>(),
            "municipality.served_count": m.iter().map(|a| a.served).collect::<Vec<_>>(),
            "municipality.affected_percent": m.iter().map(|a| percent(a.affected, a.served)).collect::<Vec<_>>(),
            "municipality.etr_time": m.iter().map(|a| a.etr).collect::<Vec<_>>(),
            "neighborhood.name": n.iter().map(|a| &a.name).collect::<Vec<_>>(),
            "neighborhood.municipality_name": n.iter().map(|a| &a.municipality).collect::<Vec<_>>(),
            "neighborhood.outage_count": n.iter().map(|a| a.outage_count).collect::<Vec<_>>(),
            "neighborhood.affected_count": n.iter().map(|a| a.affected).collect::<Vec<_>>(),
            "neighborhood.etr_time": n.iter().map(|a| a.etr).collect::<Vec<_>>(),
            "source_time": self.source_time,
            "time": self.time,
        })
    }
}

/// Supported São Paulo electric distribution companies
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Utility {
    /// CPFL Paulista (Campinas, Ribeirão Preto, Bauru, São José do Rio Preto...)
    CpflPaulista,
    /// CPFL Piratininga (Santos, Sorocaba, Jundiaí...)
    CpflPiratininga,
    /// CPFL Santa Cruz (also serves a few towns in Minas Gerais and Paraná)
    CpflSantaCruz,
    /// Enel Distribuição São Paulo (São Paulo city and 23 surrounding municipalities)
    EnelSp,
    /// EDP São Paulo (Alto Tietê, Vale do Paraíba, north coast)
    EdpSp,
    /// Neoenergia Elektro (also serves 5 towns in Mato Grosso do Sul)
    Elektro,
    // Rural electric cooperatives
    Cedrap,
    Cedri,
    Cerim,
    Ceripa,
    Cermc,
    Cernhe,
    Cerpro,
    Cerrp,
    Cervam,
    Cetril,
}

impl Utility {
    pub const ALL: [Utility; 16] = [
        Utility::CpflPaulista,
        Utility::CpflPiratininga,
        Utility::CpflSantaCruz,
        Utility::EnelSp,
        Utility::EdpSp,
        Utility::Elektro,
        Utility::Cedrap,
        Utility::Cedri,
        Utility::Cerim,
        Utility::Ceripa,
        Utility::Cermc,
        Utility::Cernhe,
        Utility::Cerpro,
        Utility::Cerrp,
        Utility::Cervam,
        Utility::Cetril,
    ];

    pub fn code(self) -> &'static str {
        match self {
            Utility::CpflPaulista => "CPFL_PAULISTA",
            Utility::CpflPiratininga => "CPFL_PIRATININGA",
            Utility::CpflSantaCruz => "CPFL_SANTACRUZ",
            Utility::EnelSp => "ENEL_SP",
            Utility::EdpSp => "EDP_SP",
            Utility::Elektro => "ELEKTRO",
            Utility::Cedrap => "CEDRAP",
            Utility::Cedri => "CEDRI",
            Utility::Cerim => "CERIM",
            Utility::Ceripa => "CERIPA",
            Utility::Cermc => "CERMC",
            Utility::Cernhe => "CERNHE",
            Utility::Cerpro => "CERPRO",
            Utility::Cerrp => "CERRP",
            Utility::Cervam => "CERVAM",
            Utility::Cetril => "CETRIL",
        }
    }

    pub fn codes() -> String {
        Self::ALL.map(Self::code).join(", ")
    }

    pub fn parse(s: &str) -> Option<Self> {
        Self::ALL.into_iter().find(|u| u.code().eq_ignore_ascii_case(s.trim()))
    }
}

/// A website that is scraped on its own schedule
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Source {
    /// Every CPFL utility comes from one feed, so they share a single request
    Cpfl(Vec<Utility>),
    Enel,
    Kaffa(Utility),
    EnergyView(Utility),
}

impl Source {
    pub fn group(utilities: &[Utility]) -> Vec<Source> {
        let mut cpfl = Vec::new();
        let mut sources = Vec::new();
        for &u in utilities {
            match u {
                Utility::CpflPaulista | Utility::CpflPiratininga | Utility::CpflSantaCruz => cpfl.push(u),
                Utility::EnelSp => sources.push(Source::Enel),
                Utility::EdpSp | Utility::Elektro => sources.push(Source::Kaffa(u)),
                Utility::Cedrap
                | Utility::Cedri
                | Utility::Cerim
                | Utility::Ceripa
                | Utility::Cermc
                | Utility::Cernhe
                | Utility::Cerpro
                | Utility::Cerrp
                | Utility::Cervam
                | Utility::Cetril => sources.push(Source::EnergyView(u)),
            }
        }
        if !cpfl.is_empty() {
            sources.insert(0, Source::Cpfl(cpfl));
        }
        sources
    }

    fn name(&self) -> String {
        match self {
            Source::Cpfl(us) => us.iter().map(|u| u.code()).collect::<Vec<_>>().join("/"),
            Source::Enel => Utility::EnelSp.code().to_string(),
            Source::Kaffa(u) | Source::EnergyView(u) => u.code().to_string(),
        }
    }

    /// One result per utility, so one bad utility doesn't discard the others
    async fn scrape(&self, http: &Client) -> Result<Vec<Result<Snapshot>>> {
        match self {
            Source::Cpfl(us) => cpfl::scrape(http, us).await,
            Source::Enel => Ok(vec![enel::scrape(http).await]),
            Source::Kaffa(u) => Ok(vec![kaffa::scrape(http, *u).await]),
            Source::EnergyView(u) => Ok(vec![energyview::scrape(http, *u).await]),
        }
    }
}

/// Scrape loop for one source
pub async fn run(
    source: Source,
    http: Client,
    cfg: Config,
    tx: mpsc::Sender<Batch>,
    mut shutdown: watch::Receiver<bool>,
) {
    let interval = Duration::from_secs(cfg.outage_interval);
    let table = cfg.table("outages");
    let name = source.name();
    info!("Scraping {} outages every {}s into {}", name, interval.as_secs(), table);
    loop {
        let started = now_ts();
        // Enel needs many requests per scrape, so don't let it hold up a shutdown
        let result = tokio::select! {
            r = source.scrape(&http) => r,
            _ = shutdown.changed() => return,
        };
        let mut rows = Vec::new();
        for snap in result.unwrap_or_else(|e| vec![Err(e)]) {
            match snap {
                Ok(mut snap) => {
                    snap.time = started;
                    debug!(
                        "{}: {} customers out in {} outages ({} municipalities, {} neighborhoods)",
                        snap.utility,
                        snap.total_affected,
                        snap.total_outages,
                        snap.municipalities.len(),
                        snap.neighborhoods.len()
                    );
                    rows.push(snap.to_row());
                }
                Err(e) => error!("Failed to scrape {} outages: {:#}", name, e),
            }
        }
        if !rows.is_empty() {
            let batch = Batch { table: table.clone(), rows, what: format!("{name} outages") };
            if tx.send(batch).await.is_err() {
                return;
            }
        }
        if cfg.once || !sleep_or_shutdown(interval, &mut shutdown).await {
            return;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn event(id: &str, muni: &str, hood: &str, affected: u32, etr: Option<i64>) -> Event {
        Event {
            id: id.into(),
            municipality: muni.into(),
            neighborhood: hood.into(),
            affected,
            etr,
            ..Default::default()
        }
    }

    #[test]
    fn outages_spanning_areas_are_counted_once() {
        let s = Snapshot::from_events(
            Utility::Elektro,
            &[
                event("1", "A", "CENTRO", 10, Some(5)),
                event("1", "A", "RURAL", 5, Some(9)),
                event("1", "B", "CENTRO", 1, None),
                event("2", "A", "CENTRO", 2, None),
            ],
        );
        assert_eq!((s.total_outages, s.total_affected), (2, 18));
        assert_eq!(s.municipalities.len(), 2);
        assert_eq!((s.municipalities[0].outage_count, s.municipalities[0].affected), (2, 17));
        assert_eq!(s.municipalities[0].etr, Some(9));
        // Same neighborhood name in different towns must not be merged
        assert_eq!(s.neighborhoods.len(), 3);
        assert_eq!(s.neighborhoods[0].affected, 12);
    }

    #[test]
    fn cpfl_shares_one_source() {
        let g = Source::group(&Utility::ALL);
        assert_eq!(g.len(), 14);
        assert!(matches!(&g[0], Source::Cpfl(us) if us.len() == 3));
    }

    #[test]
    fn codes_round_trip() {
        for u in Utility::ALL {
            assert_eq!(Utility::parse(u.code()), Some(u));
        }
    }
}
