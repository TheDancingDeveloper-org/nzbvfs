use std::fmt;

/// Which per-day allowance ran out.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BudgetKind {
    /// API hits (searches) against an indexer.
    Hits,
    /// NZB grabs (downloads) from an indexer.
    Grabs,
}

impl fmt::Display for BudgetKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Hits => "hits",
            Self::Grabs => "grabs",
        })
    }
}

/// Every error is typed so a caller can stop for the day, wait out a back-off
/// or report a fault. Nothing here sleeps. Messages never carry the API key or
/// a download URL.
#[derive(Debug)]
pub enum IndexerError {
    /// Settings missing or invalid.
    Config(String),
    /// Connection, TLS or timeout failure (already redacted).
    Transport(String),
    /// Prowlarr answered with an unexpected status (body redacted, truncated).
    Api {
        path: String,
        status: u16,
        body: String,
    },
    /// A reply was not the shape `/api/v1` documents.
    Shape {
        path: String,
        expected: &'static str,
    },
    /// Unsupported Prowlarr version.
    Version(String),
    /// The client-side daily budget for this indexer is spent. No call was made.
    BudgetExhausted {
        indexer_id: i64,
        kind: BudgetKind,
        limit: u32,
    },
    /// The indexer is backed off after a 429 or a limit reply. No call was made.
    BackedOff { indexer_id: i64, until_unix: u64 },
    /// HTTP 429. The indexers named were backed off for `retry_after_secs`.
    RateLimited {
        indexer_ids: Vec<i64>,
        retry_after_secs: u64,
    },
    /// An indexer's own "limit reached" reply. The indexers named were backed
    /// off for `retry_after_secs`.
    LimitReached {
        indexer_ids: Vec<i64>,
        retry_after_secs: u64,
    },
    /// The caller's query was not usable (bad id, empty text). No call was made.
    BadQuery(String),
    /// A download did not return an NZB document.
    NotNzb,
    /// The budget file could not be read or written.
    Store(String),
}

impl fmt::Display for IndexerError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Config(m) => write!(f, "indexer settings: {m}"),
            Self::Transport(m) => write!(f, "transport error: {m}"),
            Self::Api { path, status, body } => write!(f, "GET {path} -> {status}: {body}"),
            Self::Shape { path, expected } => write!(f, "{path}: expected {expected}"),
            Self::Version(m) => write!(f, "unsupported Prowlarr version: {m}"),
            Self::BudgetExhausted {
                indexer_id,
                kind,
                limit,
            } => write!(
                f,
                "indexer {indexer_id}: daily {kind} budget of {limit} spent"
            ),
            Self::BackedOff {
                indexer_id,
                until_unix,
            } => write!(f, "indexer {indexer_id}: backed off until {until_unix}"),
            Self::RateLimited {
                indexer_ids,
                retry_after_secs,
            } => write!(
                f,
                "HTTP 429 for indexers {indexer_ids:?}; backed off {retry_after_secs}s"
            ),
            Self::LimitReached {
                indexer_ids,
                retry_after_secs,
            } => write!(
                f,
                "limit reached for indexers {indexer_ids:?}; backed off {retry_after_secs}s"
            ),
            Self::BadQuery(m) => write!(f, "bad query: {m}"),
            Self::NotNzb => f.write_str("download did not return an NZB"),
            Self::Store(m) => write!(f, "budget store: {m}"),
        }
    }
}
impl std::error::Error for IndexerError {}

/// A secret that never prints. `Debug` and `Display` show a placeholder.
#[derive(Clone, PartialEq, Eq)]
pub struct Secret(String);

impl Secret {
    pub fn new(v: impl Into<String>) -> Self {
        Self(v.into())
    }
    pub fn expose(&self) -> &str {
        &self.0
    }
    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }
}
impl fmt::Debug for Secret {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("<redacted>")
    }
}
impl fmt::Display for Secret {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("<redacted>")
    }
}

const SECRET_PARAMS: [&str; 5] = ["apikey=", "api_key=", "token=", "password=", "passkey="];

/// Remove `key` and the value of any credential-looking query parameter.
pub fn redact(text: &str, key: &str) -> String {
    let mut s = if key.is_empty() {
        text.to_string()
    } else {
        text.replace(key, "<redacted>")
    };
    for p in SECRET_PARAMS {
        let mut from = 0;
        loop {
            let lower = s.to_ascii_lowercase();
            let Some(i) = lower[from..].find(p) else {
                break;
            };
            let start = from + i + p.len();
            let end = s[start..]
                .find(['&', ' ', '"', '\'', ')', '<', '>', '\n'])
                .map_or(s.len(), |e| start + e);
            s.replace_range(start..end, "<redacted>");
            from = start + "<redacted>".len();
        }
    }
    s
}
