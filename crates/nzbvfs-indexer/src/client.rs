use crate::budget::{BudgetStore, SkipReason};
use crate::error::{BudgetKind, IndexerError, redact};
use crate::model::{Indexer, SearchOutcome, SearchResult, parse_indexers, parse_results};
use crate::settings::{MAX_BACKOFF_SECS, ProwlarrSettings};
use crate::transport::{Request, Response, Transport, UreqTransport};
use serde_json::Value;
use std::sync::Mutex;
use std::time::Duration;

pub const API_PATH: &str = "/api/v1";
/// Prowlarr majors this client is written for.
pub const SUPPORTED_MAJORS: [u32; 2] = [1, 2];
const USENET_TV_CATEGORY: i64 = 5000;
const USENET_MOVIE_CATEGORY: i64 = 2000;
const SEARCH_LIMIT: u32 = 100;

const LIMIT_PHRASES: [&str; 7] = [
    "limit reached",
    "limit has been reached",
    "limit exceeded",
    "request limit",
    "grab limit",
    "query limit",
    "api limit",
];

/// A title id for a search. Which one to use is the caller's choice.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MediaId {
    Tvdb(u64),
    /// `tt` followed by digits.
    Imdb(String),
    Tmdb(u64),
}

impl MediaId {
    fn token(&self) -> Result<String, IndexerError> {
        Ok(match self {
            Self::Tvdb(n) => format!("{{TvdbId:{n}}}"),
            Self::Tmdb(n) => format!("{{TmdbId:{n}}}"),
            Self::Imdb(s) => {
                let digits = s.strip_prefix("tt").unwrap_or("");
                if digits.is_empty() || !digits.bytes().all(|b| b.is_ascii_digit()) {
                    return Err(IndexerError::BadQuery(format!("not an IMDb id: {s:?}")));
                }
                format!("{{ImdbId:{s}}}")
            }
        })
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub struct ProwlarrVersion {
    pub major: u32,
    pub minor: u32,
}

/// Accept the majors in [`SUPPORTED_MAJORS`]; refuse older, newer and malformed.
pub fn parse_version(raw: &str) -> Result<ProwlarrVersion, IndexerError> {
    let mut parts = raw.trim().split('.');
    let major = parts.next().and_then(|m| m.parse::<u32>().ok());
    let minor = parts
        .next()
        .and_then(|m| m.parse::<u32>().ok())
        .unwrap_or(0);
    match major {
        Some(m) if SUPPORTED_MAJORS.contains(&m) => Ok(ProwlarrVersion { major: m, minor }),
        Some(m) if m < SUPPORTED_MAJORS[0] => Err(IndexerError::Version(format!(
            "Prowlarr {raw} is older than v{}",
            SUPPORTED_MAJORS[0]
        ))),
        Some(_) => Err(IndexerError::Version(format!(
            "Prowlarr {raw} is newer than the supported v{}-v{}",
            SUPPORTED_MAJORS[0], SUPPORTED_MAJORS[1]
        ))),
        None => Err(IndexerError::Version(format!(
            "cannot read a version from {raw:?}"
        ))),
    }
}

pub struct ProwlarrClient {
    base: String,
    key: String,
    transport: Box<dyn Transport>,
    budget: BudgetStore,
    indexers: Mutex<Option<Vec<Indexer>>>,
}

impl std::fmt::Debug for ProwlarrClient {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ProwlarrClient")
            .field("base", &self.base)
            .field("key", &"<redacted>")
            .finish()
    }
}

impl ProwlarrClient {
    pub fn new(settings: &ProwlarrSettings, budget: BudgetStore) -> Self {
        Self::with_transport(
            settings,
            budget,
            Box::new(UreqTransport::new(Duration::from_secs(30))),
        )
    }

    pub(crate) fn with_transport(
        settings: &ProwlarrSettings,
        budget: BudgetStore,
        transport: Box<dyn Transport>,
    ) -> Self {
        Self {
            base: settings.url.trim_end_matches('/').to_string(),
            key: settings.api_key.expose().to_string(),
            transport,
            budget,
            indexers: Mutex::new(None),
        }
    }

    pub fn budget(&self) -> &BudgetStore {
        &self.budget
    }

    fn scrub(&self, s: &str) -> String {
        redact(s, &self.key)
    }

    /// One GET. `ids` are the indexers the call is attributed to: a 429 or a
    /// limit reply backs them off. Nothing sleeps.
    fn get(&self, target: &str, ids: &[i64], same_origin: bool) -> Result<Response, IndexerError> {
        let url = if target.starts_with("http") {
            target.to_string()
        } else {
            format!("{}{target}", self.base)
        };
        let req = Request {
            api_key: same_origin.then(|| self.key.clone()),
            url,
        };
        let resp = self
            .transport
            .send(&req)
            .map_err(|e| IndexerError::Transport(self.scrub(&e)))?;
        let path = self.scrub(target.split('?').next().unwrap_or(target));
        if resp.status == 429 {
            let secs = self.retry_secs(&resp);
            self.back_off(ids, secs)?;
            return Err(IndexerError::RateLimited {
                indexer_ids: ids.to_vec(),
                retry_after_secs: secs,
            });
        }
        if resp.status >= 400 {
            let body = String::from_utf8_lossy(&resp.body);
            if is_limit(&body) {
                let secs = self.retry_secs(&resp);
                self.back_off(ids, secs)?;
                return Err(IndexerError::LimitReached {
                    indexer_ids: ids.to_vec(),
                    retry_after_secs: secs,
                });
            }
            return Err(IndexerError::Api {
                path,
                status: resp.status,
                body: self.scrub(&body.chars().take(200).collect::<String>()),
            });
        }
        Ok(resp)
    }

    fn retry_secs(&self, resp: &Response) -> u64 {
        resp.retry_after
            .as_deref()
            .and_then(|v| v.trim().parse::<u64>().ok())
            .filter(|s| *s > 0)
            .unwrap_or(self.budget.limits().backoff_secs)
            .min(MAX_BACKOFF_SECS)
    }

    fn back_off(&self, ids: &[i64], secs: u64) -> Result<(), IndexerError> {
        for id in ids {
            self.budget.back_off(*id, secs)?;
        }
        Ok(())
    }

    /// `GET /api/v1/system/status` -> the raw version string.
    pub fn system_version(&self) -> Result<String, IndexerError> {
        let path = format!("{API_PATH}/system/status");
        let resp = self.get(&path, &[], true)?;
        let v: Value = serde_json::from_slice(&resp.body).map_err(|_| IndexerError::Shape {
            path: path.clone(),
            expected: "JSON object",
        })?;
        v.get("version")
            .and_then(Value::as_str)
            .map(str::to_string)
            .ok_or(IndexerError::Shape {
                path,
                expected: "a version string",
            })
    }

    /// Read the version and check it is one this client supports.
    pub fn check_version(&self) -> Result<ProwlarrVersion, IndexerError> {
        parse_version(&self.system_version()?)
    }

    /// `GET /api/v1/indexer`, every indexer with its capabilities. Refreshes
    /// the cache the searches use. Costs no indexer hit.
    pub fn indexers(&self) -> Result<Vec<Indexer>, IndexerError> {
        let path = format!("{API_PATH}/indexer");
        let resp = self.get(&path, &[], true)?;
        let list = parse_indexers(&resp.body, &path)?;
        *self.indexers.lock().unwrap_or_else(|p| p.into_inner()) = Some(list.clone());
        Ok(list)
    }

    fn usenet_ids(&self) -> Result<Vec<i64>, IndexerError> {
        let cached = self
            .indexers
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .clone();
        let list = match cached {
            Some(l) => l,
            None => self.indexers()?,
        };
        Ok(list
            .iter()
            .filter(|i| i.enabled && i.is_usenet())
            .map(|i| i.id)
            .collect())
    }

    /// Search a series by id, optionally one season or episode.
    pub fn search_tv(
        &self,
        id: &MediaId,
        season: Option<u32>,
        episode: Option<u32>,
    ) -> Result<SearchOutcome, IndexerError> {
        if episode.is_some() && season.is_none() {
            return Err(IndexerError::BadQuery("an episode needs a season".into()));
        }
        let mut q = id.token()?;
        if let Some(s) = season {
            q.push_str(&format!("{{Season:{s}}}"));
        }
        if let Some(e) = episode {
            q.push_str(&format!("{{Episode:{e}}}"));
        }
        self.search("tvsearch", &q, &[USENET_TV_CATEGORY])
    }

    /// Search a movie by id.
    pub fn search_movie(&self, id: &MediaId) -> Result<SearchOutcome, IndexerError> {
        self.search("movie", &id.token()?, &[USENET_MOVIE_CATEGORY])
    }

    /// Free-text search over the given categories (none = all).
    pub fn search_text(
        &self,
        text: &str,
        categories: &[i64],
    ) -> Result<SearchOutcome, IndexerError> {
        let text = text.trim();
        if text.is_empty() {
            return Err(IndexerError::BadQuery("empty search text".into()));
        }
        self.search("search", text, categories)
    }

    fn search(
        &self,
        kind: &str,
        query: &str,
        categories: &[i64],
    ) -> Result<SearchOutcome, IndexerError> {
        let all = self.usenet_ids()?;
        if all.is_empty() {
            return Ok(SearchOutcome::default());
        }
        let (ids, skipped) = self.budget.reserve_hits(&all)?;
        if ids.is_empty() {
            return Err(match skipped.first() {
                Some((id, SkipReason::BackedOff { until_unix })) => IndexerError::BackedOff {
                    indexer_id: *id,
                    until_unix: *until_unix,
                },
                Some((id, SkipReason::BudgetExhausted { limit })) => {
                    IndexerError::BudgetExhausted {
                        indexer_id: *id,
                        kind: BudgetKind::Hits,
                        limit: *limit,
                    }
                }
                None => IndexerError::BadQuery("no indexers".into()),
            });
        }
        let mut target = format!(
            "{API_PATH}/search?query={}&type={kind}&limit={SEARCH_LIMIT}",
            pct(query)
        );
        for i in &ids {
            target.push_str(&format!("&indexerIds={i}"));
        }
        for c in categories {
            target.push_str(&format!("&categories={c}"));
        }
        let resp = self.get(&target, &ids, true)?;
        let mut out = parse_results(&resp.body, &format!("{API_PATH}/search"))?;
        out.skipped = skipped;
        Ok(out)
    }

    /// Download the NZB for a result. Reserves one grab first: over budget or
    /// backed off is a typed error and no request is made. The result's
    /// download URL already carries the indexer key; it is never logged and
    /// Prowlarr's own key is sent only to Prowlarr's own origin.
    pub fn download_nzb(&self, result: &SearchResult) -> Result<Vec<u8>, IndexerError> {
        self.budget.reserve(result.indexer_id, BudgetKind::Grabs)?;
        let url = result.download_url.expose();
        let same = url.starts_with(&format!("{}/", self.base));
        let ids = [result.indexer_id];
        let resp = self.get(url, &ids, same)?;
        let head = String::from_utf8_lossy(&resp.body[..resp.body.len().min(4096)]).to_string();
        if head.to_ascii_lowercase().contains("<nzb") {
            return Ok(resp.body);
        }
        if head.to_ascii_lowercase().contains("<error") && is_limit(&head) {
            let secs = self.retry_secs(&resp);
            self.back_off(&ids, secs)?;
            return Err(IndexerError::LimitReached {
                indexer_ids: ids.to_vec(),
                retry_after_secs: secs,
            });
        }
        Err(IndexerError::NotNzb)
    }
}

fn is_limit(body: &str) -> bool {
    let b = body.to_ascii_lowercase();
    LIMIT_PHRASES.iter().any(|p| b.contains(p))
}

fn pct(s: &str) -> String {
    let mut o = String::new();
    for b in s.bytes() {
        if b.is_ascii_alphanumeric() || matches!(b, b'-' | b'.' | b'_' | b'~') {
            o.push(b as char);
        } else {
            o.push_str(&format!("%{b:02X}"));
        }
    }
    o
}
