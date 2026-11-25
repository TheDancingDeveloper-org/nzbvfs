//! Prowlarr client on `/api/v1` (WI-4580, M5 of WI-4572).
//!
//! Stage 1 of the multi-candidate design: nzbvfs searches Prowlarr itself.
//! Read-only towards Prowlarr (every call is a GET). Usenet results only.
//! A per-indexer daily budget of API hits and grabs is enforced client-side
//! and persisted; an over-budget call is a typed error and nothing sleeps.
//! HTTP 429 and "limit reached" replies are typed and back the indexer off.
//! The Prowlarr API key and every result's download URL (which embeds an
//! indexer key) are never logged or shown.
//!
//! No caller yet: the collector (M7) will use this.

mod budget;
mod client;
mod error;
mod model;
mod settings;
mod transport;

pub use budget::{BudgetStore, Clock, IndexerUsage, SkipReason, system_clock};
pub use client::{
    API_PATH, MediaId, ProwlarrClient, ProwlarrVersion, SUPPORTED_MAJORS, parse_version,
};
pub use error::{BudgetKind, IndexerError, Secret, redact};
pub use model::{
    Capabilities, Category, DownloadUrl, Indexer, SearchOutcome, SearchResult, parse_iso8601,
};
pub use settings::{
    BudgetLimits, DEFAULT_BACKOFF_SECS, DEFAULT_GRABS_PER_DAY, DEFAULT_HITS_PER_DAY, ENV_API_KEY,
    ENV_BACKOFF, ENV_GRABS, ENV_HITS, ENV_URL, KEY_API_KEY, KEY_BACKOFF, KEY_GRABS, KEY_HITS,
    KEY_URL, ProwlarrSettings, SettingsStatus,
};
