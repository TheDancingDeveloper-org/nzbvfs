//! Connection budget client (WI-5520, ED-11): nzbvfs tells nzbvault how
//! many NNTP sockets it wants per provider server and opens only as many as
//! nzbvault grants (nzbvault `docs/connection-budget.md`, v1).
//!
//! - `PUT /api/v1/budget/demand` `{"version":1,"connections":{id:n},"ttl_seconds":10}`
//!   answers `204`. It is sent at least every 2 s while a reader is active
//!   (and at once when a request finds no permit). When the readers go idle
//!   one report of zeros is sent, then none, so the TTL lapses.
//! - `GET /api/v1/budget/allowance?holder=engine` (`If-None-Match`, `304`)
//!   answers `{"version":1,"holder":"engine","servers":{id:{"allowance":n,...}}}`.
//!   Unknown fields are ignored. The engine's grant is `allowance`.
//! - A transport failure, an error status (`422` on an unknown version
//!   included) or an answer whose `version` is not 1 means nzbvault cannot
//!   arbitrate: every server falls back to `NZBVFS_BUDGET_FLOOR` (default 8)
//!   so playback still starts. A server missing from the answer gets the
//!   floor too.
//!
//! The in-process half (gates, demand, grants) is
//! [`nzbvfs_article::SocketBudget`]; [`BudgetClient`] drives it from a thread
//! of its own, so no reader ever waits on nzbvault's HTTP.

use std::collections::BTreeMap;
use std::env;
use std::io;
use std::sync::Arc;
use std::time::{Duration, Instant};

use nzbvfs_article::{GrantSource, SocketBudget};
use serde::{Deserialize, Serialize};

use crate::api::ApiError;

/// The contract version this client speaks.
pub const BUDGET_VERSION: u32 = 1;
/// The TTL nzbvault keeps a demand report for.
pub const DEMAND_TTL_SECS: u64 = 10;
/// The longest gap between demand reports while a reader is active.
pub const REPORT_INTERVAL: Duration = Duration::from_secs(2);
/// How often the grant is re-read while some server wants more than it has.
pub const STARVED_POLL: Duration = Duration::from_millis(200);

/// `PUT /budget/demand`'s body.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct DemandReport {
    pub version: u32,
    pub connections: BTreeMap<String, u64>,
    pub ttl_seconds: u64,
}

/// One server in `GET /budget/allowance`'s answer. Unknown fields are
/// ignored; only `allowance` (the engine's grant) is acted on.
#[derive(Clone, Debug, Default, PartialEq, Eq, Deserialize)]
pub struct ServerAllowance {
    #[serde(default)]
    pub limit: u64,
    #[serde(default)]
    pub headroom: u64,
    #[serde(default)]
    pub allowance: u64,
    #[serde(default)]
    pub engine_demand: u64,
    #[serde(default)]
    pub verifier_active: u64,
}

/// `GET /budget/allowance?holder=engine`'s answer.
#[derive(Clone, Debug, Default, PartialEq, Eq, Deserialize)]
pub struct Allowance {
    #[serde(default)]
    pub version: u32,
    #[serde(default)]
    pub holder: String,
    #[serde(default)]
    pub servers: BTreeMap<String, ServerAllowance>,
}

/// What an allowance read found.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum AllowanceOutcome {
    /// `304`: the grants have not changed since `etag`.
    NotModified,
    Fresh {
        allowance: Allowance,
        etag: Option<String>,
    },
}

/// The arbiter as nzbvfs uses it; tests supply an in-memory one.
pub trait BudgetApi: Send + Sync {
    fn put_demand(&self, report: &DemandReport) -> Result<(), ApiError>;
    fn allowance(&self, etag: Option<&str>) -> Result<AllowanceOutcome, ApiError>;
}

/// nzbvault's budget routes over HTTP with a bearer token. The token travels
/// only in the `Authorization` header and is never in an error.
pub struct HttpBudgetApi {
    base: String,
    token: String,
    agent: ureq::Agent,
}

impl std::fmt::Debug for HttpBudgetApi {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("HttpBudgetApi")
            .field("base", &self.base)
            .finish_non_exhaustive()
    }
}

const PREFIX: &str = "/api/v1";
const MAX_JSON_BYTES: u64 = 1024 * 1024;

impl HttpBudgetApi {
    /// `base` is nzbvault's URL; a trailing `/api/v1` is accepted.
    pub fn new(base: &str, token: String, timeout: Duration) -> Self {
        let base = base.trim().trim_end_matches('/');
        let base = base.strip_suffix(PREFIX).unwrap_or(base).to_string();
        let agent = ureq::Agent::config_builder()
            .http_status_as_error(false)
            .timeout_global(Some(timeout))
            .build()
            .into();
        HttpBudgetApi { base, token, agent }
    }

    fn url(&self, path: &str) -> String {
        format!("{}{PREFIX}{path}", self.base)
    }
}

fn status_error(url: &str, status: u16) -> ApiError {
    let message = format!("{url}: HTTP {status}");
    if status == 429 || status >= 500 || status == 408 {
        ApiError::transient(message)
    } else {
        ApiError::fatal(message)
    }
}

impl BudgetApi for HttpBudgetApi {
    fn put_demand(&self, report: &DemandReport) -> Result<(), ApiError> {
        let url = self.url("/budget/demand");
        let body = serde_json::to_vec(report)
            .map_err(|error| ApiError::fatal(format!("demand JSON: {error}")))?;
        let response = self
            .agent
            .put(&url)
            .header("Content-Type", "application/json")
            .header("Authorization", &format!("Bearer {}", self.token))
            .header("User-Agent", "nzbvfs-budget/0.1")
            .send(&body[..])
            .map_err(|error| ApiError::transient(format!("{url}: {error}")))?;
        match response.status().as_u16() {
            200..=299 => Ok(()),
            status => Err(status_error(&url, status)),
        }
    }

    fn allowance(&self, etag: Option<&str>) -> Result<AllowanceOutcome, ApiError> {
        let url = self.url("/budget/allowance?holder=engine");
        let mut request = self
            .agent
            .get(&url)
            .header("Accept", "application/json")
            .header("Authorization", &format!("Bearer {}", self.token))
            .header("User-Agent", "nzbvfs-budget/0.1");
        if let Some(etag) = etag {
            request = request.header("If-None-Match", etag);
        }
        let response = request
            .call()
            .map_err(|error| ApiError::transient(format!("{url}: {error}")))?;
        match response.status().as_u16() {
            304 => Ok(AllowanceOutcome::NotModified),
            200 => {
                let etag = response
                    .headers()
                    .get("ETag")
                    .and_then(|value| value.to_str().ok())
                    .map(str::to_string);
                let body = response
                    .into_body()
                    .with_config()
                    .limit(MAX_JSON_BYTES)
                    .read_to_vec()
                    .map_err(|error| ApiError::transient(format!("{url}: body: {error}")))?;
                let allowance = serde_json::from_slice(&body)
                    .map_err(|error| ApiError::fatal(format!("{url}: unexpected JSON: {error}")))?;
                Ok(AllowanceOutcome::Fresh { allowance, etag })
            }
            status => Err(status_error(&url, status)),
        }
    }
}

/// Budget settings from the environment. `None` when `NZBVFS_BUDGET_URL` is
/// unset or empty (no budget: the pool behaves as before).
///
/// - `NZBVFS_BUDGET_URL`: nzbvault's base URL.
/// - The token: `NZBVFS_BUDGET_TOKEN_FILE`, else
///   `NZBVFS_READY_FEEDBACK_TOKEN_FILE`, else `NZBVFS_READY_TOKEN_FILE`
///   (nzbvault's `budget` capability is held by verifier-capable tokens,
///   which the engine's ready+feedback token is).
/// - `NZBVFS_BUDGET_FLOOR`: the grant per server while nzbvault cannot be
///   reached (default 8, at least 1).
/// - `NZBVFS_BUDGET_TIMEOUT_SECS`: per HTTP request (default 2).
/// - `NZBVFS_BUDGET_INTAKE_MAX`: most sockets intake work adds to a server's
///   demand (default 16, capped at the server's connections; 0 keeps the
///   old trickle of one).
#[derive(Clone)]
pub struct BudgetEnv {
    pub url: String,
    pub token: String,
    pub floor: usize,
    pub intake_max: usize,
    pub timeout: Duration,
}

impl std::fmt::Debug for BudgetEnv {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("BudgetEnv")
            .field("url", &self.url)
            .field("floor", &self.floor)
            .field("intake_max", &self.intake_max)
            .field("timeout", &self.timeout)
            .finish_non_exhaustive()
    }
}

impl BudgetEnv {
    pub fn client(&self) -> HttpBudgetApi {
        HttpBudgetApi::new(&self.url, self.token.clone(), self.timeout)
    }
}

/// Read [`BudgetEnv`] from the environment. Errors name the variable, never
/// a token.
pub fn budget_from_env() -> io::Result<Option<BudgetEnv>> {
    let Some(url) = env::var("NZBVFS_BUDGET_URL")
        .ok()
        .map(|url| url.trim().to_string())
        .filter(|url| !url.is_empty())
    else {
        return Ok(None);
    };
    if !(url.starts_with("http://") || url.starts_with("https://")) {
        return Err(crate::invalid(
            "NZBVFS_BUDGET_URL: expected an http(s) URL".into(),
        ));
    }
    let token = [
        "NZBVFS_BUDGET_TOKEN_FILE",
        "NZBVFS_READY_FEEDBACK_TOKEN_FILE",
        "NZBVFS_READY_TOKEN_FILE",
    ]
    .into_iter()
    .find_map(|name| {
        env::var(name)
            .ok()
            .filter(|path| !path.trim().is_empty())
            .map(|path| (name, path))
    })
    .ok_or_else(|| {
        crate::invalid(
            "NZBVFS_BUDGET_URL is set but none of NZBVFS_BUDGET_TOKEN_FILE, \
             NZBVFS_READY_FEEDBACK_TOKEN_FILE or NZBVFS_READY_TOKEN_FILE is"
                .into(),
        )
    })
    .and_then(|(name, path)| crate::read_token(name, path.trim()))?;
    let floor = crate::number(
        "NZBVFS_BUDGET_FLOOR",
        nzbvfs_article::budget::DEFAULT_FLOOR as u64,
    )?;
    if floor == 0 {
        return Err(crate::invalid(
            "NZBVFS_BUDGET_FLOOR: must be at least 1".into(),
        ));
    }
    Ok(Some(BudgetEnv {
        url,
        token,
        floor: floor as usize,
        intake_max: crate::number(
            "NZBVFS_BUDGET_INTAKE_MAX",
            nzbvfs_article::budget::DEFAULT_INTAKE_CAP as u64,
        )? as usize,
        timeout: Duration::from_secs(crate::number("NZBVFS_BUDGET_TIMEOUT_SECS", 2)?.max(1)),
    }))
}

/// Drives a [`SocketBudget`] from nzbvault: reports demand, applies grants,
/// falls back to the floor.
pub struct BudgetClient {
    budget: Arc<SocketBudget>,
    api: Arc<dyn BudgetApi>,
    etag: Option<String>,
    /// Whether the last report sent said a reader was active.
    reported_active: bool,
    last_report: Option<(Instant, BTreeMap<String, usize>)>,
    reachable: Option<bool>,
}

impl BudgetClient {
    pub fn new(budget: Arc<SocketBudget>, api: Arc<dyn BudgetApi>) -> Self {
        BudgetClient {
            budget,
            api,
            etag: None,
            reported_active: false,
            last_report: None,
            reachable: None,
        }
    }

    fn unreachable(&mut self, error: &ApiError) {
        if self.reachable != Some(false) {
            log::warn!(
                "nzbvfs-budget: nzbvault cannot arbitrate ({error}); using the floor of {} per server",
                self.budget.floor()
            );
        }
        self.reachable = Some(false);
        // A later 304 must not keep the floor: read the grants afresh.
        self.etag = None;
        self.budget.fall_back_to_floor();
    }

    fn apply(&mut self, allowance: &Allowance) {
        if allowance.version != BUDGET_VERSION {
            let error = ApiError::fatal(format!(
                "allowance version {} (this client speaks {BUDGET_VERSION})",
                allowance.version
            ));
            self.unreachable(&error);
            return;
        }
        if self.reachable != Some(true) {
            log::info!("nzbvfs-budget: following nzbvault's grants");
        }
        self.reachable = Some(true);
        for server in self.budget.servers() {
            match allowance.servers.get(&server) {
                Some(entry) => self.budget.set_grant(
                    &server,
                    usize::try_from(entry.allowance).unwrap_or(usize::MAX),
                ),
                None => self.budget.set_grant(&server, self.budget.floor()),
            }
        }
        self.budget.set_source(GrantSource::Arbiter);
    }

    /// One round: report demand when due, then read the grants. Returns how
    /// long to wait before the next round.
    pub fn step(&mut self) -> Duration {
        let now = Instant::now();
        let (demand, active) = self.budget.demand_at(now);
        let due = match &self.last_report {
            None => true,
            Some((at, last)) => now.duration_since(*at) >= REPORT_INTERVAL || *last != demand,
        };
        // The first round always reports (zeros when idle), so nzbvault knows
        // the servers and the startup floor gives way to its grants.
        let report =
            (active && due) || (!active && self.reported_active) || self.last_report.is_none();
        if report {
            let body = DemandReport {
                version: BUDGET_VERSION,
                connections: demand
                    .iter()
                    .map(|(server, n)| (server.clone(), if active { *n as u64 } else { 0 }))
                    .collect(),
                ttl_seconds: DEMAND_TTL_SECS,
            };
            match self.api.put_demand(&body) {
                Ok(()) => {
                    self.budget.record_report(true);
                    self.reported_active = active;
                    self.last_report = Some((now, demand));
                }
                Err(error) => {
                    self.budget.record_report(false);
                    self.unreachable(&error);
                    self.last_report = Some((now, demand));
                    return REPORT_INTERVAL.min(STARVED_POLL * 5);
                }
            }
        }
        // Idle and already told nzbvault so: nothing to read until a reader
        // comes back (the grants lapse with the TTL on nzbvault's side).
        if report || active || self.reachable.is_none() {
            match self.api.allowance(self.etag.as_deref()) {
                Ok(AllowanceOutcome::NotModified) => {}
                Ok(AllowanceOutcome::Fresh { allowance, etag }) => {
                    self.etag = etag;
                    self.apply(&allowance);
                }
                Err(error) => self.unreachable(&error),
            }
        }
        if active && self.budget.starved() {
            STARVED_POLL
        } else {
            REPORT_INTERVAL
        }
    }

    /// Run rounds until the process exits, waking early when a request finds
    /// its server short of permits.
    pub fn run(mut self) {
        loop {
            let seen = self.budget.demand_generation();
            let wait = self.step();
            self.budget.wait_demand(seen, wait);
        }
    }

    /// Start [`Self::run`] on a thread of its own.
    pub fn spawn(self) -> io::Result<std::thread::JoinHandle<()>> {
        std::thread::Builder::new()
            .name("nzbvfs-budget".into())
            .spawn(move || self.run())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn unknown_fields_are_ignored_and_missing_ones_default() {
        let allowance: Allowance = serde_json::from_str(
            r#"{"version":1,"holder":"engine","extra":true,
                "servers":{"a":{"limit":50,"headroom":5,"allowance":12,"new":1},"b":{}}}"#,
        )
        .unwrap();
        assert_eq!(allowance.servers["a"].allowance, 12);
        assert_eq!(allowance.servers["b"], ServerAllowance::default());
    }

    #[test]
    fn the_demand_body_matches_the_contract() {
        let report = DemandReport {
            version: 1,
            connections: BTreeMap::from([("news:563".to_string(), 12)]),
            ttl_seconds: 10,
        };
        assert_eq!(
            serde_json::to_string(&report).unwrap(),
            r#"{"version":1,"connections":{"news:563":12},"ttl_seconds":10}"#
        );
    }

    #[test]
    fn the_api_prefix_is_not_doubled() {
        let api = HttpBudgetApi::new(
            "http://vault:8080/api/v1/",
            "t".into(),
            Duration::from_secs(1),
        );
        assert_eq!(
            api.url("/budget/demand"),
            "http://vault:8080/api/v1/budget/demand"
        );
    }
}
