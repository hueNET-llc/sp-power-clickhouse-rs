use std::time::Duration;

use anyhow::{bail, Context, Result};
use chrono::{DateTime, NaiveDateTime, TimeZone, Utc};
use chrono_tz::America::Sao_Paulo;
use reqwest::Client;
use serde_json::Value;
use tokio::sync::watch;

/// Browser-like User-Agent: the outage map CDNs sometimes reject unknown clients
pub const USER_AGENT: &str = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 \
     (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36";

/// GET a URL and decode it as JSON, failing on non-2xx responses
pub async fn get_json(http: &Client, url: &str, params: &[(&str, &str)]) -> Result<Value> {
    let resp = http
        .get(url)
        .query(params)
        .send()
        .await
        .with_context(|| format!("GET {url}"))?;
    let status = resp.status();
    if !status.is_success() {
        bail!("GET {url}: HTTP {status}");
    }
    resp.json()
        .await
        .with_context(|| format!("GET {url}: invalid JSON"))
}

/// Sleep for `dur`, returning `false` early if shutdown was requested
pub async fn sleep_or_shutdown(dur: Duration, shutdown: &mut watch::Receiver<bool>) -> bool {
    if *shutdown.borrow() {
        return false;
    }
    tokio::select! {
        _ = tokio::time::sleep(dur) => true,
        _ = shutdown.changed() => false,
    }
}

/// Read a count encoded as a JSON number or a numeric string
pub fn count(v: &Value) -> Option<u32> {
    let n = match v {
        Value::Number(n) => n.as_f64()?,
        Value::String(s) => s.trim().parse().ok()?,
        _ => return None,
    };
    Some(n.max(0.0).round() as u32)
}

/// Uppercase, strip Portuguese accents and collapse whitespace, so the same town
/// is spelled the same by every utility ("São  Paulo" -> "SAO PAULO")
pub fn normalize_name(s: &str) -> String {
    let folded: String = s
        .to_uppercase()
        .chars()
        .map(|c| match c {
            'Á' | 'À' | 'Â' | 'Ã' | 'Ä' => 'A',
            'É' | 'È' | 'Ê' | 'Ë' => 'E',
            'Í' | 'Ì' | 'Î' | 'Ï' => 'I',
            'Ó' | 'Ò' | 'Ô' | 'Õ' | 'Ö' => 'O',
            'Ú' | 'Ù' | 'Û' | 'Ü' => 'U',
            'Ç' => 'C',
            'Ñ' => 'N',
            c => c,
        })
        .collect();
    folded.split_whitespace().collect::<Vec<_>>().join(" ")
}

/// Normalized name of a JSON string field, "UNKNOWN" if missing or blank
pub fn name_or_unknown(v: &Value) -> String {
    match normalize_name(v.as_str().unwrap_or_default()) {
        s if s.is_empty() => "UNKNOWN".to_string(),
        s => s,
    }
}

pub fn percent(affected: u32, served: Option<u32>) -> Option<f32> {
    served
        .filter(|s| *s > 0)
        .map(|s| (affected as f64 / s as f64 * 100.0) as f32)
}

/// Parse the timestamp formats used by the outage maps into unix seconds.
/// Strings without an offset are São Paulo local time.
pub fn parse_time(v: &Value) -> Option<i64> {
    let s = v.as_str()?.trim();
    let ts = if let Ok(dt) = DateTime::parse_from_rfc3339(s) {
        dt.timestamp()
    } else {
        let naive = ["%Y-%m-%dT%H:%M:%S%.f", "%Y-%m-%d %H:%M:%S%.f", "%d/%m/%Y %H:%M:%S"]
            .iter()
            .find_map(|f| NaiveDateTime::parse_from_str(s, f).ok())?;
        Sao_Paulo.from_local_datetime(&naive).earliest()?.timestamp()
    };
    // Guard against placeholder dates (0001-01-01, 1970, 9999...) that would not fit DateTime
    (946_684_800..4_102_444_800).contains(&ts).then_some(ts)
}

pub fn now_ts() -> i64 {
    Utc::now().timestamp()
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn times() {
        // 2026-12-26 02:05:48 BRT (UTC-3)
        let t = Some(1_798_261_548);
        assert_eq!(parse_time(&json!("26/12/2026 02:05:48")), t);
        assert_eq!(parse_time(&json!("2026-12-26T02:05:48")), t);
        assert_eq!(parse_time(&json!("2026-12-26 02:05:48.6108760")), t);
        assert_eq!(parse_time(&json!("2026-12-26T05:05:48.000Z")), t);
        assert_eq!(parse_time(&json!("2026-12-26T02:05:48-03:00")), t);
        assert_eq!(parse_time(&json!("0001-01-01T00:00:00")), None);
        assert_eq!(parse_time(&json!("")), None);
        assert_eq!(parse_time(&json!(null)), None);
    }

    #[test]
    fn names() {
        assert_eq!(normalize_name(" São  Lourenço da Serra "), "SAO LOURENCO DA SERRA");
        assert_eq!(name_or_unknown(&json!("")), "UNKNOWN");
        assert_eq!(name_or_unknown(&json!(null)), "UNKNOWN");
    }

    #[test]
    fn counts_and_percent() {
        assert_eq!(count(&json!(12)), Some(12));
        assert_eq!(count(&json!("12")), Some(12));
        assert_eq!(count(&json!(null)), None);
        assert_eq!(percent(1, Some(4)), Some(25.0));
        assert_eq!(percent(1, Some(0)), None);
        assert_eq!(percent(1, None), None);
    }
}
