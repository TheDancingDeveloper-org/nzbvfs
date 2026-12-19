//! nzbvault's Ready API, as this crate uses it (nzbvault `internal/api/ready.go`).
//!
//! - `GET /api/v1/ready?cursor=&limit=`: bound slots in slot order, a page at
//!   a time, with `X-Ready-Seq` and an `ETag` over the page.
//! - `GET /api/v1/ready/changes?since=&limit=`: binds and unbinds after
//!   `since`; `410 Gone` when `since` is older than nzbvault keeps.
//! - `GET /api/v1/releases/{id}/nzb?sha=`: the NZB bytes.
//! - `POST /api/v1/ready/feedback`: a release failed (verifier token).
//!
//! [`ReadyApi`] is the seam: [`HttpReadyApi`](crate::HttpReadyApi) is the real
//! client, tests use an in-memory one.

use serde::{Deserialize, Serialize};

/// One bound slot (nzbvault `ReadyItem`). Unknown ids and year are absent.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReadyItem {
    pub slot: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub title_id: String,
    /// `movie` or `tv`.
    #[serde(rename = "type")]
    pub media_type: String,
    #[serde(default, skip_serializing_if = "is_zero")]
    pub tmdb_id: i64,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub imdb_id: String,
    #[serde(default, skip_serializing_if = "is_zero")]
    pub tvdb_id: i64,
    pub title: String,
    #[serde(default, skip_serializing_if = "is_zero")]
    pub year: i64,
    #[serde(default)]
    pub season: i64,
    #[serde(default)]
    pub episode: i64,
    pub release_id: String,
    pub nzb_sha256: String,
    #[serde(default)]
    pub inner_name: String,
    #[serde(default)]
    pub container: String,
    #[serde(default)]
    pub size: i64,
    #[serde(default)]
    pub facts_version: i64,
    #[serde(default)]
    pub slot_since: i64,
    #[serde(default)]
    pub binding_rev: i64,
    /// The release's real name, which [`crate::rank`] reads language,
    /// resolution and source tags from (WI-5816). nzbvault leaves it empty.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub release_name: String,
    /// The name the release was posted under (may be obfuscated).
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub posted_name: String,
    /// The whole release's size in bytes (`size` is the served member's).
    #[serde(default, skip_serializing_if = "is_zero")]
    pub release_size: i64,
}

fn is_zero(value: &i64) -> bool {
    *value == 0
}

/// One page of `GET /ready`.
#[derive(Clone, Debug, Default, PartialEq, Eq, Deserialize)]
pub struct ReadyPage {
    #[serde(default)]
    pub items: Vec<ReadyItem>,
    #[serde(default)]
    pub next_cursor: String,
}

/// The answer to one `GET /ready` page request.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ListOutcome {
    /// A page, its ETag and the ready sequence read before it.
    Page {
        page: ReadyPage,
        etag: Option<String>,
        seq: i64,
    },
    /// `304`: the page matches the ETag sent.
    NotModified { seq: i64 },
}

/// One entry of `GET /ready/changes`.
#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
pub struct ReadyChange {
    pub seq: i64,
    /// `bind` or `unbind`.
    pub action: String,
    pub slot: String,
    #[serde(default)]
    pub reason: String,
    #[serde(default)]
    pub binding_rev: i64,
    /// A bind's binding *now*, when the slot is still bound.
    #[serde(default)]
    pub item: Option<ReadyItem>,
}

/// A page of `GET /ready/changes`.
#[derive(Clone, Debug, Default, PartialEq, Eq, Deserialize)]
pub struct ChangesPage {
    #[serde(default)]
    pub changes: Vec<ReadyChange>,
    pub next_seq: i64,
    #[serde(default)]
    pub has_more: bool,
}

/// The answer to `GET /ready/changes`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ChangesOutcome {
    Changes(ChangesPage),
    /// `410`: `since` is older than nzbvault keeps; resync from `/ready`.
    Gone,
}

/// `POST /ready/feedback` body (nzbvault `core.ReadyFeedback`).
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct Feedback {
    pub release_id: String,
    pub nzb_sha256: String,
    /// `health` or `size_mismatch`.
    pub reason: String,
    #[serde(skip)]
    pub kind: FeedbackKind,
    #[serde(skip_serializing_if = "is_zero")]
    pub advertised_size: i64,
    #[serde(skip_serializing_if = "is_zero")]
    pub actual_size: i64,
    #[serde(skip_serializing_if = "String::is_empty")]
    pub planner: String,
    #[serde(skip_serializing_if = "String::is_empty")]
    pub detail: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub offset: Option<u64>,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum FeedbackKind {
    MissingArticles,
    ReadError,
    Layout,
    SizeMismatch,
    #[default]
    Other,
}

/// The `planner` nzbvfs names itself as in feedback.
pub const PLANNER: &str = "nzbvfs";

/// A failed API call. `transient` failures (a timeout, a 5xx, 429) are
/// retried; the rest are final for the request that made them.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ApiError {
    pub transient: bool,
    pub message: String,
}

impl ApiError {
    pub fn transient(message: impl Into<String>) -> Self {
        ApiError {
            transient: true,
            message: message.into(),
        }
    }

    pub fn fatal(message: impl Into<String>) -> Self {
        ApiError {
            transient: false,
            message: message.into(),
        }
    }
}

impl std::fmt::Display for ApiError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.message)
    }
}

impl std::error::Error for ApiError {}

/// What the syncer needs from nzbvault. Calls block; the syncer runs them on
/// the blocking pool.
pub trait ReadyApi: Send + Sync + 'static {
    /// One `/ready` page after `cursor` (empty for the first). `etag` is sent
    /// as `If-None-Match`.
    fn list(&self, cursor: &str, limit: usize, etag: Option<&str>)
    -> Result<ListOutcome, ApiError>;
    /// `/ready/changes` after `since`.
    fn changes(&self, since: i64, limit: usize) -> Result<ChangesOutcome, ApiError>;
    /// The NZB bytes of `release_id` at `sha256`.
    fn fetch_nzb(&self, release_id: &str, sha256: &str) -> Result<Vec<u8>, ApiError>;
    /// Report a release that cannot be served.
    fn feedback(&self, feedback: &Feedback) -> Result<(), ApiError>;
}
