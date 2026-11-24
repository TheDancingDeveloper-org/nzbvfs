//! nzbvfs title health, read in-process (WI-4540). Port of arr-sync's
//! `health.py`, but the source is the catalogue rather than
//! `GET /api/health/members`.
//!
//! Reading fails closed: no clear answer is an error, and an error means no
//! swap acts in that cycle. `tripped` (the audit circuit breaker) also means
//! no swap acts.

use std::collections::BTreeMap;
use std::fmt;

use nzbvfs_catalog::Catalog;
use serde_json::Value;

pub const STATE_UNPLAYABLE: &str = "unplayable";
pub const STATE_HEALTHY: &str = "healthy";
pub const STATE_DEGRADED: &str = "degraded";
pub const STATE_UNRECOVERABLE: &str = "unrecoverable";

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HealthError(pub String);

impl fmt::Display for HealthError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "nzbvfs health: {}", self.0)
    }
}
impl std::error::Error for HealthError {}

/// One title as the auditor publishes it. `path` is the absolute mount path.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Member {
    pub path: String,
    pub state: String,
    pub confirmed: bool,
    /// Unix seconds.
    pub checked_at: Option<i64>,
    pub release: Option<String>,
    /// The auditor marks a degraded title as beyond repair.
    pub beyond_repair: bool,
}

impl Member {
    /// The auditor gave up on this title.
    pub fn unrecoverable(&self) -> bool {
        self.state == STATE_UNRECOVERABLE || (self.state == STATE_DEGRADED && self.beyond_repair)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct Snapshot {
    pub tripped: bool,
    pub members: BTreeMap<String, Member>,
}

impl Snapshot {
    pub fn confirmed_unplayable(&self) -> Vec<&Member> {
        self.members
            .values()
            .filter(|m| m.state == STATE_UNPLAYABLE && m.confirmed)
            .collect()
    }

    pub fn unrecoverable_members(&self) -> Vec<&Member> {
        self.members
            .values()
            .filter(|m| m.unrecoverable())
            .collect()
    }

    pub fn get(&self, path: &str) -> Option<&Member> {
        self.members.get(path)
    }

    /// Strict parse of the `/api/health/members` document: a payload without
    /// a boolean `tripped` or a `members` list is an error.
    pub fn from_json(payload: &Value) -> Result<Self, HealthError> {
        let bad = |m: &str| Err(HealthError(m.to_string()));
        let Some(obj) = payload.as_object() else {
            return bad("expected a JSON object");
        };
        let Some(tripped) = obj.get("tripped").and_then(Value::as_bool) else {
            return bad("'tripped' must be a boolean");
        };
        let Some(list) = obj.get("members").and_then(Value::as_array) else {
            return bad("'members' must be a list");
        };
        let mut members = BTreeMap::new();
        for raw in list {
            let Some(m) = raw.as_object() else {
                return bad("each member must be an object");
            };
            let path = match m.get("path").and_then(Value::as_str) {
                Some(p) if p.starts_with('/') => p.to_string(),
                _ => return bad("member path must be an absolute path"),
            };
            let Some(state) = m.get("state").and_then(Value::as_str) else {
                return bad("member state must be a string");
            };
            let confirmed = match m.get("confirmed") {
                None => false,
                Some(v) => match v.as_bool() {
                    Some(b) => b,
                    None => return bad("member 'confirmed' must be a boolean"),
                },
            };
            let checked_at = m
                .get("checked_at")
                .and_then(Value::as_str)
                .and_then(crate::time::parse_iso);
            let release = m
                .get("release")
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty())
                .map(str::to_string);
            members.insert(
                path.clone(),
                Member {
                    path,
                    state: state.to_string(),
                    confirmed,
                    checked_at,
                    release,
                    beyond_repair: m.get("beyond_repair").and_then(Value::as_bool) == Some(true),
                },
            );
        }
        Ok(Snapshot { tripped, members })
    }
}

/// Where health comes from. An `Err` means no clear answer.
pub trait HealthSource: Send + Sync {
    fn snapshot(&self) -> Result<Snapshot, HealthError>;
}

/// Health read straight from the catalogue the auditor writes to.
pub struct CatalogHealth {
    catalog: Catalog,
    mount: String,
}

impl CatalogHealth {
    /// `mount` is where the library is mounted, the path form Sonarr knows.
    pub fn new(catalog: Catalog, mount: impl Into<String>) -> Self {
        Self {
            catalog,
            mount: mount.into().trim_end_matches('/').to_string(),
        }
    }
}

impl HealthSource for CatalogHealth {
    fn snapshot(&self) -> Result<Snapshot, HealthError> {
        let tripped = self
            .catalog
            .audit_tripped()
            .map_err(|e| HealthError(e.to_string()))?;
        let rows = self
            .catalog
            .published_health(None, None)
            .map_err(|e| HealthError(e.to_string()))?;
        let mut members = BTreeMap::new();
        for (path, release, health) in rows {
            let full = format!("{}/{}", self.mount, path.trim_start_matches('/'));
            let state = health.state.as_str();
            members.insert(
                full.clone(),
                Member {
                    path: full,
                    state: state.to_string(),
                    confirmed: state == STATE_UNPLAYABLE,
                    checked_at: health.checked_at,
                    release: Some(release).filter(|r| !r.is_empty()),
                    beyond_repair: false,
                },
            );
        }
        Ok(Snapshot { tripped, members })
    }
}
