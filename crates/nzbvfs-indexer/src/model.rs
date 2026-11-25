use crate::error::IndexerError;
use serde_json::Value;
use std::fmt;

/// A result's download URL. It embeds the indexer's API key, so `Debug`
/// hides it and nothing in this crate logs it.
#[derive(Clone, PartialEq, Eq)]
pub struct DownloadUrl(String);

impl DownloadUrl {
    pub fn expose(&self) -> &str {
        &self.0
    }
}
impl fmt::Debug for DownloadUrl {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("<download-url redacted>")
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Category {
    pub id: i64,
    pub name: String,
}

/// One Usenet search result. Torrent results never become one.
#[derive(Debug, Clone, PartialEq)]
pub struct SearchResult {
    pub indexer_id: i64,
    pub indexer: String,
    pub guid: String,
    pub title: String,
    pub size: u64,
    /// Age in days as Prowlarr reports it.
    pub age_days: Option<f64>,
    /// Post date, seconds since the Unix epoch (from `publishDate`).
    pub published_unix: Option<i64>,
    pub categories: Vec<Category>,
    pub grabs: Option<u32>,
    pub download_url: DownloadUrl,
}

#[derive(Debug, Clone, Default, PartialEq)]
pub struct Capabilities {
    pub categories: Vec<Category>,
    pub supports_raw_search: bool,
    pub search_params: Vec<String>,
    pub tv_search_params: Vec<String>,
    pub movie_search_params: Vec<String>,
    pub limits_max: Option<u32>,
    pub limits_default: Option<u32>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct Indexer {
    pub id: i64,
    pub name: String,
    /// `usenet` or `torrent`, lower-cased.
    pub protocol: String,
    pub enabled: bool,
    pub capabilities: Capabilities,
}

impl Indexer {
    pub fn is_usenet(&self) -> bool {
        self.protocol == "usenet"
    }
}

/// Counts for what a search left out, so a caller can tell "nothing found"
/// from "everything was filtered".
#[derive(Debug, Clone, Default, PartialEq)]
pub struct SearchOutcome {
    pub results: Vec<SearchResult>,
    pub dropped_torrent: usize,
    pub dropped_malformed: usize,
    /// Indexers left out for budget or back-off, with the typed reason.
    pub skipped: Vec<(i64, crate::budget::SkipReason)>,
}

fn categories(v: Option<&Value>) -> Vec<Category> {
    v.and_then(Value::as_array)
        .map(|a| {
            a.iter()
                .filter_map(|c| {
                    Some(Category {
                        id: c.get("id")?.as_i64()?,
                        name: c.get("name").and_then(Value::as_str).unwrap_or("").into(),
                    })
                })
                .collect()
        })
        .unwrap_or_default()
}

fn strings(v: Option<&Value>) -> Vec<String> {
    v.and_then(Value::as_array)
        .map(|a| {
            a.iter()
                .filter_map(|s| s.as_str().map(str::to_string))
                .collect()
        })
        .unwrap_or_default()
}

pub(crate) fn parse_indexers(body: &[u8], path: &str) -> Result<Vec<Indexer>, IndexerError> {
    let shape = || IndexerError::Shape {
        path: path.into(),
        expected: "array of indexers",
    };
    let v: Value = serde_json::from_slice(body).map_err(|_| shape())?;
    let arr = v.as_array().ok_or_else(shape)?;
    let mut out = Vec::new();
    for i in arr {
        let (Some(id), Some(name)) = (
            i.get("id").and_then(Value::as_i64),
            i.get("name").and_then(Value::as_str),
        ) else {
            continue;
        };
        let c = i.get("capabilities").unwrap_or(&Value::Null);
        let lim = |k: &str| {
            c.get(k)
                .and_then(Value::as_u64)
                .map(|n| n.min(u32::MAX.into()) as u32)
        };
        out.push(Indexer {
            id,
            name: name.into(),
            protocol: i
                .get("protocol")
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_ascii_lowercase(),
            enabled: i.get("enable").and_then(Value::as_bool).unwrap_or(false),
            capabilities: Capabilities {
                categories: categories(c.get("categories")),
                supports_raw_search: c
                    .get("supportsRawSearch")
                    .and_then(Value::as_bool)
                    .unwrap_or(false),
                search_params: strings(c.get("searchParams")),
                tv_search_params: strings(c.get("tvSearchParams")),
                movie_search_params: strings(c.get("movieSearchParams")),
                limits_max: lim("limitsMax"),
                limits_default: lim("limitsDefault"),
            },
        });
    }
    Ok(out)
}

/// Parse `/api/v1/search`. Usenet only: a torrent (or protocol-less) row is
/// counted and dropped; a row missing a field we rely on is counted and dropped.
pub(crate) fn parse_results(body: &[u8], path: &str) -> Result<SearchOutcome, IndexerError> {
    let shape = || IndexerError::Shape {
        path: path.into(),
        expected: "array of search results",
    };
    let v: Value = serde_json::from_slice(body).map_err(|_| shape())?;
    let arr = v.as_array().ok_or_else(shape)?;
    let mut out = SearchOutcome::default();
    for r in arr {
        match r
            .get("protocol")
            .and_then(Value::as_str)
            .map(str::to_ascii_lowercase)
            .as_deref()
        {
            Some("usenet") => {}
            _ => {
                out.dropped_torrent += 1;
                continue;
            }
        }
        let s = |k: &str| {
            r.get(k)
                .and_then(Value::as_str)
                .filter(|v| !v.is_empty())
                .map(str::to_string)
        };
        let (Some(indexer_id), Some(guid), Some(title), Some(url)) = (
            r.get("indexerId").and_then(Value::as_i64),
            s("guid"),
            s("title"),
            s("downloadUrl").filter(|u| u.starts_with("http://") || u.starts_with("https://")),
        ) else {
            out.dropped_malformed += 1;
            continue;
        };
        out.results.push(SearchResult {
            indexer_id,
            indexer: s("indexer").unwrap_or_default(),
            guid,
            title,
            size: r.get("size").and_then(Value::as_u64).unwrap_or(0),
            age_days: r.get("age").and_then(Value::as_f64),
            published_unix: s("publishDate").and_then(|d| parse_iso8601(&d)),
            categories: categories(r.get("categories")),
            grabs: r
                .get("grabs")
                .and_then(Value::as_u64)
                .map(|n| n.min(u32::MAX.into()) as u32),
            download_url: DownloadUrl(url),
        });
    }
    Ok(out)
}

/// `YYYY-MM-DDTHH:MM:SS[.fff](Z|±HH:MM)` to Unix seconds. A missing zone is UTC.
pub fn parse_iso8601(s: &str) -> Option<i64> {
    let b = s.as_bytes();
    if b.len() < 19 || b[4] != b'-' || b[7] != b'-' || !matches!(b[10], b'T' | b' ') {
        return None;
    }
    let n = |r: std::ops::Range<usize>| s.get(r)?.parse::<i64>().ok();
    let (y, mo, d) = (n(0..4)?, n(5..7)?, n(8..10)?);
    let (h, mi, sec) = (n(11..13)?, n(14..16)?, n(17..19)?);
    if !(1..=12).contains(&mo) || !(1..=31).contains(&d) || h > 23 || mi > 59 || sec > 60 {
        return None;
    }
    let mut rest = &s[19..];
    if let Some(r) = rest.strip_prefix('.') {
        rest = r.trim_start_matches(|c: char| c.is_ascii_digit());
    }
    let offset = match rest.as_bytes().first() {
        None | Some(b'Z') | Some(b'z') => 0,
        Some(&sign @ (b'+' | b'-')) => {
            let hh: i64 = rest.get(1..3)?.parse().ok()?;
            let mm: i64 = rest
                .get(3..)
                .map(|t| t.trim_start_matches(':'))
                .filter(|t| !t.is_empty())
                .map_or(Some(0), |t| t.get(..2)?.parse().ok())?;
            let o = hh * 3600 + mm * 60;
            if sign == b'-' { -o } else { o }
        }
        _ => return None,
    };
    // Days from civil (Howard Hinnant).
    let y2 = if mo <= 2 { y - 1 } else { y };
    let era = y2.div_euclid(400);
    let yoe = y2 - era * 400;
    let doy = (153 * (if mo > 2 { mo - 3 } else { mo + 9 }) + 2) / 5 + d - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    let days = era * 146_097 + doe - 719_468;
    Some(days * 86_400 + h * 3600 + mi * 60 + sec - offset)
}
