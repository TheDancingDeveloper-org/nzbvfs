//! Bring folders Plex has never heard of into Plex (WI-5923).
//!
//! The per-folder refresh ([`crate::plex_refresh`]) only queues a folder when
//! sync binds, renames or removes it, so folders published before it was
//! switched on are never queued, and Plex gets no change events through the
//! rclone WebDAV mount. This pass lists each mapped Plex section's items and
//! their file paths (`GET /library/sections/{id}/all?type=1,4`, paged), maps them back
//! to `/ready` folders with the refresh path mapping, compares them with the
//! folders nzbvfs publishes, and queues the unknown ones into the same
//! [`RefreshQueue`], at most a batch per pass so a backlog of thousands does
//! not become a scan storm through the mount. A folder still waiting in that
//! queue is left alone, not counted as tried, and takes a place in the batch.
//!
//! Runs on startup, then every `NZBVFS_PLEX_RECONCILE_SECS` (default 21600).
//! While a backlog remains (a pass hit the cap) the next pass comes sooner,
//! after `NZBVFS_PLEX_RECONCILE_BACKLOG_SECS` (default 1800, never later than
//! the normal interval). Off unless `NZBVFS_PLEX_URL` is set, like the
//! refresh itself; `NZBVFS_PLEX_RECONCILE_SECS=0` turns just this pass off.
//!
//! - `NZBVFS_PLEX_RECONCILE_BATCH` (default 100): folders queued per pass.
//! - `NZBVFS_PLEX_RECONCILE_PAGE` (default 200, at most 1000): Plex items per
//!   request.
//! - `NZBVFS_PLEX_RECONCILE_MAX_PASSES` (default 3): times one folder is
//!   queued while Plex still lacks it. After that the pass gives up on it (a
//!   folder with no video, or one Plex cannot probe) until nzbvfs restarts or
//!   Plex lists it, so a stuck folder never turns into a refresh every pass.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::env;
use std::io;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use nzbvfs_catalog::Catalog;

use crate::plex_refresh::{HttpPlex, PlexConfig, RefreshQueue};

/// Reconcile settings.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ReconcileConfig {
    /// Time between passes; zero turns the pass off.
    pub interval: Duration,
    /// Time to the next pass while a backlog remains.
    pub backlog_interval: Duration,
    /// Most folders queued per pass.
    pub batch: usize,
    /// Items asked of Plex per request.
    pub page: usize,
    /// Most times a pass queues one folder Plex still lacks.
    pub max_passes: u32,
}

impl Default for ReconcileConfig {
    fn default() -> Self {
        ReconcileConfig {
            interval: Duration::from_secs(21_600),
            backlog_interval: Duration::from_secs(1_800),
            batch: 100,
            page: 200,
            max_passes: 3,
        }
    }
}

fn number(name: &str, default: u64) -> io::Result<u64> {
    match env::var(name) {
        Ok(value) if !value.trim().is_empty() => value.trim().parse().map_err(|error| {
            io::Error::new(io::ErrorKind::InvalidInput, format!("{name}: {error}"))
        }),
        _ => Ok(default),
    }
}

impl ReconcileConfig {
    pub fn from_env() -> io::Result<Self> {
        let default = Self::default();
        let interval = Duration::from_secs(number(
            "NZBVFS_PLEX_RECONCILE_SECS",
            default.interval.as_secs(),
        )?);
        let backlog = Duration::from_secs(
            number(
                "NZBVFS_PLEX_RECONCILE_BACKLOG_SECS",
                default.backlog_interval.as_secs(),
            )?
            .max(1),
        );
        Ok(ReconcileConfig {
            interval,
            backlog_interval: backlog.min(interval),
            batch: (number("NZBVFS_PLEX_RECONCILE_BATCH", default.batch as u64)? as usize).max(1),
            page: (number("NZBVFS_PLEX_RECONCILE_PAGE", default.page as u64)? as usize)
                .clamp(1, 1000),
            max_passes: number(
                "NZBVFS_PLEX_RECONCILE_MAX_PASSES",
                default.max_passes as u64,
            )?
            .max(1) as u32,
        })
    }
}

/// One page of a Plex section's items.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct PlexPage {
    /// Every file or folder path of the items on this page.
    pub paths: Vec<String>,
    /// Items on this page.
    pub size: usize,
    /// Items in the section.
    pub total: usize,
}

/// How the reconcile pass reads Plex's library.
pub trait PlexLibrary: Send + Sync {
    /// Items `start..start + size` of `section`. The error must not contain
    /// the token.
    fn page(&self, section: u64, start: usize, size: usize) -> Result<PlexPage, String>;
}

/// Read the paths out of a `/library/sections/{id}/all` JSON answer: each
/// movie's or episode's `Media[].Part[].file`, and any `Location[].path`.
pub fn parse_page(body: &str) -> Result<PlexPage, String> {
    let value: serde_json::Value =
        serde_json::from_str(body).map_err(|error| format!("Plex answer is not JSON: {error}"))?;
    let container = value
        .get("MediaContainer")
        .ok_or("Plex answer has no MediaContainer")?;
    let mut paths = Vec::new();
    let items = container
        .get("Metadata")
        .and_then(|m| m.as_array())
        .map(Vec::as_slice)
        .unwrap_or_default();
    for item in items {
        for location in item
            .get("Location")
            .and_then(|l| l.as_array())
            .into_iter()
            .flatten()
        {
            if let Some(path) = location.get("path").and_then(|p| p.as_str()) {
                paths.push(path.to_string());
            }
        }
        for media in item
            .get("Media")
            .and_then(|m| m.as_array())
            .into_iter()
            .flatten()
        {
            for part in media
                .get("Part")
                .and_then(|p| p.as_array())
                .into_iter()
                .flatten()
            {
                if let Some(file) = part.get("file").and_then(|f| f.as_str()) {
                    paths.push(file.to_string());
                }
            }
        }
    }
    let count = |key: &str| {
        container
            .get(key)
            .and_then(|v| v.as_u64())
            .map(|v| v as usize)
    };
    let size = count("size").unwrap_or(items.len());
    Ok(PlexPage {
        paths,
        size,
        total: count("totalSize").unwrap_or(size),
    })
}

impl PlexLibrary for HttpPlex {
    fn page(&self, section: u64, start: usize, size: usize) -> Result<PlexPage, String> {
        // Movies (1) and episodes (4): only those carry file paths. A show
        // section's default listing is its shows, without any path.
        let url = format!(
            "{}/library/sections/{section}/all?type=1,4",
            self.base_url()
        );
        let mut response = self
            .agent()
            .get(&url)
            .header("X-Plex-Token", self.token())
            .header("Accept", "application/json")
            .header("X-Plex-Container-Start", start.to_string())
            .header("X-Plex-Container-Size", size.to_string())
            .call()
            .map_err(|error| match error {
                ureq::Error::StatusCode(code) => format!("Plex answered HTTP {code}"),
                error => error.to_string().replace(self.token(), "<token>"),
            })?;
        let body = response
            .body_mut()
            .read_to_string()
            .map_err(|error| error.to_string().replace(self.token(), "<token>"))?;
        parse_page(&body)
    }
}

/// What one pass found.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ReconcileReport {
    /// Folders nzbvfs publishes in the sections Plex could list.
    pub published: usize,
    /// Of those, folders Plex has.
    pub known: usize,
    /// Folders queued this pass.
    pub queued: usize,
    /// Unknown folders left for later passes (over the batch cap).
    pub backlog: usize,
    /// Unknown folders already waiting in the refresh queue.
    pub waiting: usize,
    /// Unknown folders not queued because they hit the pass limit.
    pub given_up: usize,
    /// Sections whose Plex listing failed; their folders were not compared.
    pub failed_sections: usize,
}

/// The reconcile pass.
pub struct Reconciler {
    plex: PlexConfig,
    config: ReconcileConfig,
    library: Arc<dyn PlexLibrary>,
    queue: Arc<RefreshQueue>,
    /// How often each folder was queued by a pass. A folder Plex still lacks
    /// after being queued (say, it holds no video) goes behind the fresh ones,
    /// so it cannot starve them out of the batch.
    attempts: Mutex<HashMap<String, u32>>,
}

impl Reconciler {
    pub fn new(
        plex: PlexConfig,
        config: ReconcileConfig,
        library: Arc<dyn PlexLibrary>,
        queue: Arc<RefreshQueue>,
    ) -> Self {
        Reconciler {
            plex,
            config,
            library,
            queue,
            attempts: Mutex::new(HashMap::new()),
        }
    }

    /// The real HTTP library.
    pub fn from_config(
        plex: PlexConfig,
        config: ReconcileConfig,
        queue: Arc<RefreshQueue>,
    ) -> Self {
        let library = Arc::new(HttpPlex::new(&plex));
        Self::new(plex, config, library, queue)
    }

    /// Published folders per section, from catalogue paths such as
    /// `/Movies/Dune (2021)/Dune.mkv`: `/Movies/Dune (2021)`.
    pub fn published(
        &self,
        paths: impl IntoIterator<Item = String>,
    ) -> BTreeMap<u64, BTreeSet<String>> {
        let mut by_section: BTreeMap<u64, BTreeSet<String>> = BTreeMap::new();
        for path in paths {
            if let Some((folder, section, _)) = self.plex.map(&path) {
                by_section.entry(section).or_default().insert(folder);
            }
        }
        by_section
    }

    /// Every folder of one Plex section, paging through its items.
    fn known(&self, section: u64) -> Result<BTreeSet<String>, String> {
        let prefix = format!("{}/", self.plex.path_prefix);
        let mut known = BTreeSet::new();
        let mut start = 0;
        loop {
            let page = self.library.page(section, start, self.config.page)?;
            for path in &page.paths {
                if let Some(rest) = path.strip_prefix(&prefix)
                    && let Some((folder, _, _)) = self.plex.map(&format!("/{rest}"))
                {
                    known.insert(folder);
                }
            }
            start += page.size;
            if page.size == 0 || start >= page.total {
                return Ok(known);
            }
        }
    }

    /// One pass over the published catalogue paths (blocking: Plex calls).
    pub fn reconcile(&self, paths: impl IntoIterator<Item = String>) -> ReconcileReport {
        let published = self.published(paths);
        let mut report = ReconcileReport::default();
        let mut unknown: Vec<(u32, String)> = Vec::new();
        let mut attempts = self.attempts.lock().unwrap_or_else(|e| e.into_inner());
        let all: BTreeSet<&String> = published.values().flatten().collect();
        attempts.retain(|folder, _| all.contains(folder));
        for (section, folders) in &published {
            let known = match self.known(*section) {
                Ok(known) => known,
                Err(error) => {
                    report.failed_sections += 1;
                    log::warn!(
                        "nzbvfs-ready: plex reconcile section={section} could not list Plex: {error}"
                    );
                    continue;
                }
            };
            report.published += folders.len();
            for folder in folders {
                if known.contains(folder) {
                    report.known += 1;
                    attempts.remove(folder);
                } else if self.queue.contains(folder) {
                    report.waiting += 1;
                } else {
                    let tried = attempts.get(folder).copied().unwrap_or(0);
                    if tried >= self.config.max_passes {
                        report.given_up += 1;
                    } else {
                        unknown.push((tried, folder.clone()));
                    }
                }
            }
        }
        unknown.sort();
        // Folders still waiting count towards the batch, so passes during a long
        // Plex scan do not pile up.
        let batch = self.config.batch.saturating_sub(report.waiting);
        report.backlog = unknown.len().saturating_sub(batch);
        for (_, folder) in unknown.into_iter().take(batch) {
            self.queue.queue(&folder);
            let tried = attempts.entry(folder.clone()).or_default();
            *tried += 1;
            if *tried >= self.config.max_passes {
                log::warn!(
                    "nzbvfs-ready: plex reconcile queued {folder} {tried} times and Plex still lacks it; giving up on it until restart"
                );
            }
            report.queued += 1;
        }
        log::info!(
            "nzbvfs-ready: plex reconcile published={} known={} queued={} backlog={} waiting={} given_up={} failed_sections={}",
            report.published,
            report.known,
            report.queued,
            report.backlog,
            report.waiting,
            report.given_up,
            report.failed_sections
        );
        report
    }

    /// Run a pass now and then, forever: the first at once, the next after
    /// the interval, or sooner while a backlog remains.
    pub async fn run(self: Arc<Self>, catalog: Catalog) {
        if self.config.interval.is_zero() {
            return;
        }
        loop {
            let this = Arc::clone(&self);
            let catalog = catalog.clone();
            let report = tokio::task::spawn_blocking(move || {
                let paths = match catalog.ready_slots() {
                    Ok(slots) => slots.into_iter().map(|slot| slot.path).collect::<Vec<_>>(),
                    Err(error) => {
                        log::warn!("nzbvfs-ready: plex reconcile cannot list slots: {error}");
                        return None;
                    }
                };
                Some(this.reconcile(paths))
            })
            .await
            .unwrap_or_else(|error| {
                log::warn!("nzbvfs-ready: plex reconcile task failed: {error}");
                None
            });
            let wait = match report {
                Some(report) if report.backlog > 0 || report.failed_sections > 0 => {
                    self.config.backlog_interval
                }
                _ => self.config.interval,
            };
            tokio::time::sleep(wait).await;
        }
    }
}
