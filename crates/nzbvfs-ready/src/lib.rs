//! Ready intake (WI-5512, ED-1): a slot-named tree fed by nzbvault's Ready
//! API, replacing Ether's `/webdav/ready`.
//!
//! nzbvault binds each wanted title ("slot") to one verified release. This
//! crate follows those bindings ([`ReadySync`]): it pages `/ready`, follows
//! `/ready/changes` from the stored sequence, opens each bound NZB through
//! the engine (`Engine::open_named` plus the intake completeness check), and
//! publishes the chosen member in the catalogue's ready tree at its slot path
//! (`/Movies/<Title> (<Year>)/...`, `/TV/<Show>/Season NN/...`) with the
//! layout's exact size. nzbvfs-http serves that tree under `/ready`.
//!
//! - [`api`]: the API shapes and the [`ReadyApi`] seam.
//! - [`HttpReadyApi`]: the real client.
//! - [`paths`]: Ether-compatible slot paths.
//! - [`deobfuscate`]: real names for an obfuscated posting from its PAR2.
//! - [`ReadySync`]: the syncer.
//! - [`facts`]: `nzbvfs probe`'s media facts (nzbvault's `ProbeFacts`),
//!   from the same open path the syncer uses (WI-5513, ED-2).
//! - [`ReadFeedback`]: tells nzbvault, once per slot and binding rev, about
//!   a ready path whose reads fail for good (WI-5513, ED-2).
//! - [`explorer`]: nzb-explorer's `/api/v1/ready` feed as the other source
//!   (`NZB_EXPLORER_URL`, `NZB_EXPLORER_API_KEY`; WI-5693). Its slots are
//!   releases, so the syncer keeps one slot per title: the best release
//!   that opens is bound, the rest stand by (WI-5816).
//! - [`plex_reconcile`]: queues published folders Plex does not know
//!   (`NZBVFS_PLEX_RECONCILE_*`; WI-5923).
//! - [`plex_refresh`]: asks Plex to refresh just a changed folder, after a
//!   delay (`NZBVFS_PLEX_URL`, ...; gh-168).
//! - [`rank`]: how a title's releases are ranked (`NZBVFS_READY_RANK`).
//! - [`config_from_env`]: `NZBVFS_READY_URL`, `NZBVFS_READY_TOKEN_FILE`, ...
//! - [`budget`]: the connection-budget client (WI-5520, ED-11): demand to
//!   nzbvault, grants back, `NZBVFS_BUDGET_URL` and `NZBVFS_BUDGET_FLOOR`.

pub mod api;
pub mod budget;
mod client;
pub mod deobfuscate;
pub mod explorer;
pub mod facts;
mod feedback;
pub mod paths;
pub mod plex_reconcile;
pub mod plex_refresh;
pub mod plex_sessions;
pub mod rank;
mod sync;

use std::env;
use std::fs;
use std::io;
use std::time::Duration;

pub use api::{
    ApiError, ChangesOutcome, ChangesPage, Feedback, FeedbackKind, ListOutcome, ReadyApi,
    ReadyChange, ReadyItem, ReadyPage,
};
pub use budget::{BudgetClient, BudgetEnv, HttpBudgetApi, budget_from_env};
pub use client::HttpReadyApi;
pub use explorer::HttpExplorerApi;
pub use feedback::ReadFeedback;
pub use plex_reconcile::{ReconcileConfig, Reconciler};
pub use plex_refresh::{PlexConfig, RefreshQueue};
pub use sync::{
    Applied, OpenFailure, ReadySync, SyncConfig, SyncError, SyncReport, choose_member,
    collapse_duplicate_titles, open_and_check, open_for_ready, retire_duplicate_folders,
};

/// Ready intake settings from the environment. `None` when
/// `NZBVFS_READY_URL` is unset or empty (intake off).
///
/// - `NZBVFS_READY_URL`: nzbvault's base URL.
/// - `NZBVFS_READY_TOKEN_FILE`: a file holding the read token (required).
/// - `NZBVFS_READY_FEEDBACK_TOKEN_FILE`: the verifier-role token for
///   `/ready/feedback`; defaults to the read token.
/// - `NZBVFS_READY_INTERVAL_SECS` (default 30), `NZBVFS_READY_PAGE_LIMIT`
///   (500), `NZBVFS_READY_OPEN_CONCURRENCY` (2),
///   `NZBVFS_READY_INTAKE_CONCURRENCY` (8), `NZBVFS_READY_RETRY_SECS` (60),
///   `NZBVFS_READY_TIMEOUT_SECS` (60).
/// - `NZBVFS_READY_RANK`: the order a title's releases are ranked in when
///   the source lists releases (nzb-explorer; WI-5816), e.g.
///   `language,resolution,source,obfuscation,size` (the default). See
///   [`rank`].
#[derive(Clone)]
pub struct ReadyEnv {
    /// Which catalogue feeds the ready tree.
    pub source: ReadySource,
    pub url: String,
    /// The bearer token (nzbvault) or the `X-Api-Key` (nzb-explorer).
    pub token: String,
    pub feedback_token: Option<String>,
    pub interval: Duration,
    pub timeout: Duration,
    pub sync: SyncConfig,
    /// Plex folder refresh; `None` (off) unless `NZBVFS_PLEX_URL` is set.
    pub plex: Option<PlexConfig>,
}

/// The catalogue behind the ready tree.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ReadySource {
    /// nzbvault's Ready API (`NZBVFS_READY_URL`).
    Nzbvault,
    /// nzb-explorer's `/api/v1/ready` feed (`NZB_EXPLORER_URL`).
    NzbExplorer,
}

impl std::fmt::Debug for ReadyEnv {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ReadyEnv")
            .field("source", &self.source)
            .field("url", &self.url)
            .field("interval", &self.interval)
            .field("sync", &self.sync)
            .finish_non_exhaustive()
    }
}

impl ReadyEnv {
    /// The API these settings describe, whichever the source.
    pub fn api(&self) -> std::sync::Arc<dyn ReadyApi> {
        match self.source {
            ReadySource::Nzbvault => std::sync::Arc::new(self.client()),
            ReadySource::NzbExplorer => std::sync::Arc::new(HttpExplorerApi::new(
                &self.url,
                self.token.clone(),
                self.timeout,
            )),
        }
    }

    /// The HTTP client these settings describe.
    pub fn client(&self) -> HttpReadyApi {
        HttpReadyApi::new(
            &self.url,
            self.token.clone(),
            self.feedback_token.clone(),
            self.timeout,
        )
    }
}

fn invalid(message: String) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidInput, message)
}

fn read_token(name: &str, path: &str) -> io::Result<String> {
    let token = fs::read_to_string(path)
        .map_err(|error| invalid(format!("{name}: cannot read the token file: {error}")))?;
    let token = token.trim().to_string();
    if token.is_empty() {
        return Err(invalid(format!("{name}: the token file is empty")));
    }
    Ok(token)
}

fn number(name: &str, default: u64) -> io::Result<u64> {
    match env::var(name) {
        Ok(value) if !value.trim().is_empty() => value
            .trim()
            .parse()
            .map_err(|error| invalid(format!("{name}: {error}"))),
        _ => Ok(default),
    }
}

/// The key of the nzb-explorer source: `NZB_EXPLORER_API_KEY`, or the file
/// named by `NZB_EXPLORER_API_KEY_FILE`.
fn explorer_key() -> io::Result<String> {
    if let Ok(path) = env::var("NZB_EXPLORER_API_KEY_FILE")
        && !path.trim().is_empty()
    {
        return read_token("NZB_EXPLORER_API_KEY_FILE", path.trim());
    }
    match env::var("NZB_EXPLORER_API_KEY") {
        Ok(key) if !key.trim().is_empty() => Ok(key.trim().to_string()),
        _ => Err(invalid(
            "NZB_EXPLORER_URL is set but NZB_EXPLORER_API_KEY (or NZB_EXPLORER_API_KEY_FILE) is not"
                .into(),
        )),
    }
}

/// Read [`ReadyEnv`] from the environment. Errors name the variable, never a
/// token.
///
/// `NZB_EXPLORER_URL` (with `NZB_EXPLORER_API_KEY` or
/// `NZB_EXPLORER_API_KEY_FILE`) selects the nzb-explorer source and wins over
/// `NZBVFS_READY_URL`; unset, the nzbvault source below applies, so the
/// cutover is an env switch. The explorer's default page limit is 200 (its
/// maximum is 1000); the `NZBVFS_READY_*` interval, timeout, limit and
/// concurrency settings apply to both sources.
pub fn config_from_env() -> io::Result<Option<ReadyEnv>> {
    if let Some(url) = env::var("NZB_EXPLORER_URL")
        .ok()
        .map(|url| url.trim().to_string())
        .filter(|url| !url.is_empty())
    {
        if !(url.starts_with("http://") || url.starts_with("https://")) {
            return Err(invalid("NZB_EXPLORER_URL: expected an http(s) URL".into()));
        }
        let token = explorer_key()?;
        return Ok(Some(settings(
            ReadySource::NzbExplorer,
            url,
            token,
            None,
            200,
        )?));
    }
    let Some(url) = env::var("NZBVFS_READY_URL")
        .ok()
        .map(|url| url.trim().to_string())
        .filter(|url| !url.is_empty())
    else {
        return Ok(None);
    };
    if !(url.starts_with("http://") || url.starts_with("https://")) {
        return Err(invalid("NZBVFS_READY_URL: expected an http(s) URL".into()));
    }
    let token_file = env::var("NZBVFS_READY_TOKEN_FILE")
        .ok()
        .filter(|path| !path.trim().is_empty())
        .ok_or_else(|| {
            invalid("NZBVFS_READY_URL is set but NZBVFS_READY_TOKEN_FILE is not".into())
        })?;
    let token = read_token("NZBVFS_READY_TOKEN_FILE", token_file.trim())?;
    let feedback_token = match env::var("NZBVFS_READY_FEEDBACK_TOKEN_FILE") {
        Ok(path) if !path.trim().is_empty() => {
            Some(read_token("NZBVFS_READY_FEEDBACK_TOKEN_FILE", path.trim())?)
        }
        _ => None,
    };
    Ok(Some(settings(
        ReadySource::Nzbvault,
        url,
        token,
        feedback_token,
        500,
    )?))
}

fn settings(
    source: ReadySource,
    url: String,
    token: String,
    feedback_token: Option<String>,
    default_limit: u64,
) -> io::Result<ReadyEnv> {
    let page_limit = number("NZBVFS_READY_PAGE_LIMIT", default_limit)?;
    if !(1..=2000).contains(&page_limit) {
        return Err(invalid("NZBVFS_READY_PAGE_LIMIT: expected 1-2000".into()));
    }
    Ok(ReadyEnv {
        source,
        url,
        token,
        feedback_token,
        interval: Duration::from_secs(number("NZBVFS_READY_INTERVAL_SECS", 30)?.max(1)),
        timeout: Duration::from_secs(number("NZBVFS_READY_TIMEOUT_SECS", 60)?.max(1)),
        sync: SyncConfig {
            page_limit: page_limit as usize,
            open_concurrency: number("NZBVFS_READY_OPEN_CONCURRENCY", 8)?.max(1) as usize,
            intake_concurrency: number("NZBVFS_READY_INTAKE_CONCURRENCY", 8)?.max(1) as usize,
            retry_after: Duration::from_secs(number("NZBVFS_READY_RETRY_SECS", 60)?),
            check_intake: number("NZBVFS_READY_CHECK_INTAKE", 0)? != 0,
            // nzb-explorer lists releases, not titles (WI-5816).
            one_slot_per_title: source == ReadySource::NzbExplorer,
            rank: rank::RankConfig::from_env().map_err(invalid)?,
        },
        plex: PlexConfig::from_env()?,
    })
}
