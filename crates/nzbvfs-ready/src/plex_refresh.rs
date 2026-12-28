//! Ask Plex to refresh only the folder that changed (gh-168).
//!
//! After the syncer publishes, renames or removes a title's folder under
//! `/ready`, the folder is queued here. Once a folder has waited out the delay
//! (longer than the consumer's rclone dir cache) and a quiet debounce window,
//! it is sent once, however many times it was queued, as
//! `GET {base}/library/sections/{id}/refresh?path={urlencoded plex path}`
//! with the token in the `X-Plex-Token` header (never in the URL, so it does
//! not reach logs). Off unless `NZBVFS_PLEX_URL` is set.
//!
//! Plex answers 200 to a refresh sent during a full library scan, but often
//! never runs it, so due folders wait here until no library scan is running.
//! Folder refreshes do queue behind each other (measured: bursts of 94-100 each
//! ran as many folder scans), so all due folders are then sent together.
//!
//! - `NZBVFS_PLEX_URL`: Plex base URL, e.g. `http://plex:32400`. Unset: off.
//! - `NZBVFS_PLEX_TOKEN` or `NZBVFS_PLEX_TOKEN_FILE`: the token (required).
//! - `NZBVFS_PLEX_SECTIONS`: top-level folder to section id, e.g.
//!   `Movies=13,TV=14`. Folders not listed are never refreshed.
//! - `NZBVFS_PLEX_PATH_PREFIX`: where Plex sees the ready tree (default
//!   `/mnt/nzbvfs-ready/ready`).
//! - `NZBVFS_PLEX_DELAY_SECS` (default 960, 16 min), `NZBVFS_PLEX_DEBOUNCE_SECS`
//!   (30), `NZBVFS_PLEX_RETRY_SECS` (60), `NZBVFS_PLEX_MAX_ATTEMPTS` (3),
//!   `NZBVFS_PLEX_TIMEOUT_SECS` (30).

use std::collections::{BTreeMap, HashMap};
use std::env;
use std::fs;
use std::io;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

/// Plex refresh settings.
#[derive(Clone)]
pub struct PlexConfig {
    pub base_url: String,
    pub token: String,
    /// Top-level folder (`Movies`) to Plex library section id.
    pub sections: BTreeMap<String, u64>,
    /// The ready tree's path as Plex sees it.
    pub path_prefix: String,
    /// How long a folder waits after it is first queued.
    pub delay: Duration,
    /// A folder is sent only after this long without being queued again.
    pub debounce: Duration,
    /// Wait before retrying a failed refresh.
    pub retry_delay: Duration,
    /// Attempts per folder, the first included.
    pub max_attempts: u32,
    pub timeout: Duration,
}

impl std::fmt::Debug for PlexConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PlexConfig")
            .field("base_url", &self.base_url)
            .field("sections", &self.sections)
            .field("path_prefix", &self.path_prefix)
            .field("delay", &self.delay)
            .field("debounce", &self.debounce)
            .finish_non_exhaustive()
    }
}

fn invalid(message: String) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidInput, message)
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

/// Parse `Movies=13,TV=14`.
pub fn parse_sections(text: &str) -> Result<BTreeMap<String, u64>, String> {
    let mut sections = BTreeMap::new();
    for part in text.split(',').map(str::trim).filter(|p| !p.is_empty()) {
        let (name, id) = part
            .split_once('=')
            .ok_or_else(|| format!("expected Name=ID, got {part:?}"))?;
        let id = id
            .trim()
            .parse()
            .map_err(|_| format!("section id for {:?} is not a number", name.trim()))?;
        sections.insert(name.trim().trim_matches('/').to_string(), id);
    }
    Ok(sections)
}

impl PlexConfig {
    /// Read the settings; `None` (off) when `NZBVFS_PLEX_URL` is unset.
    /// Errors name a variable, never the token.
    pub fn from_env() -> io::Result<Option<PlexConfig>> {
        let Some(base_url) = env::var("NZBVFS_PLEX_URL")
            .ok()
            .map(|url| url.trim().trim_end_matches('/').to_string())
            .filter(|url| !url.is_empty())
        else {
            return Ok(None);
        };
        if !(base_url.starts_with("http://") || base_url.starts_with("https://")) {
            return Err(invalid("NZBVFS_PLEX_URL: expected an http(s) URL".into()));
        }
        let token = match env::var("NZBVFS_PLEX_TOKEN_FILE") {
            Ok(path) if !path.trim().is_empty() => fs::read_to_string(path.trim())
                .map_err(|error| {
                    invalid(format!(
                        "NZBVFS_PLEX_TOKEN_FILE: cannot read the token file: {error}"
                    ))
                })?
                .trim()
                .to_string(),
            _ => env::var("NZBVFS_PLEX_TOKEN")
                .map(|token| token.trim().to_string())
                .unwrap_or_default(),
        };
        if token.is_empty() {
            return Err(invalid(
                "NZBVFS_PLEX_URL is set but NZBVFS_PLEX_TOKEN (or NZBVFS_PLEX_TOKEN_FILE) is not"
                    .into(),
            ));
        }
        let sections = parse_sections(&env::var("NZBVFS_PLEX_SECTIONS").unwrap_or_default())
            .map_err(|error| invalid(format!("NZBVFS_PLEX_SECTIONS: {error}")))?;
        if sections.is_empty() {
            return Err(invalid(
                "NZBVFS_PLEX_URL is set but NZBVFS_PLEX_SECTIONS is not (e.g. Movies=13,TV=14)"
                    .into(),
            ));
        }
        let path_prefix = env::var("NZBVFS_PLEX_PATH_PREFIX")
            .ok()
            .map(|p| p.trim().trim_end_matches('/').to_string())
            .filter(|p| !p.is_empty())
            .unwrap_or_else(|| "/mnt/nzbvfs-ready/ready".to_string());
        Ok(Some(PlexConfig {
            base_url,
            token,
            sections,
            path_prefix,
            delay: Duration::from_secs(number("NZBVFS_PLEX_DELAY_SECS", 960)?),
            debounce: Duration::from_secs(number("NZBVFS_PLEX_DEBOUNCE_SECS", 30)?),
            retry_delay: Duration::from_secs(number("NZBVFS_PLEX_RETRY_SECS", 60)?),
            max_attempts: number("NZBVFS_PLEX_MAX_ATTEMPTS", 3)?.max(1) as u32,
            timeout: Duration::from_secs(number("NZBVFS_PLEX_TIMEOUT_SECS", 30)?.max(1)),
        }))
    }

    /// The folder a catalogue path belongs to, with its section id and the
    /// path Plex sees: `/Movies/Dune (2021)/x.mkv` and
    /// `/TV/Show/Season 01/e.mkv` give `/Movies/Dune (2021)` and `/TV/Show`.
    /// `None` when the top-level folder has no section.
    pub fn map(&self, path: &str) -> Option<(String, u64, String)> {
        let mut parts = path.split('/').filter(|part| !part.is_empty());
        let top = parts.next()?;
        let title = parts.next()?;
        let section = *self.sections.get(top)?;
        let folder = format!("/{top}/{title}");
        let plex_path = format!("{}{folder}", self.path_prefix);
        Some((folder, section, plex_path))
    }
}

/// Percent-encode everything but unreserved characters.
pub fn urlencode(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    for byte in text.bytes() {
        if byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'.' | b'_' | b'~') {
            out.push(byte as char);
        } else {
            out.push_str(&format!("%{byte:02X}"));
        }
    }
    out
}

/// Time source, injectable so tests need no sleeping.
pub trait Clock: Send + Sync {
    /// Time since an arbitrary fixed origin.
    fn now(&self) -> Duration;
}

/// The real, monotonic clock.
pub struct SystemClock(Instant);

impl SystemClock {
    pub fn new() -> Self {
        SystemClock(Instant::now())
    }
}

impl Default for SystemClock {
    fn default() -> Self {
        Self::new()
    }
}

impl Clock for SystemClock {
    fn now(&self) -> Duration {
        self.0.elapsed()
    }
}

/// How a refresh reaches Plex.
pub trait PlexSender: Send + Sync {
    /// Refresh `plex_path` in `section`. The error must not contain the token.
    fn refresh(&self, section: u64, plex_path: &str) -> Result<(), String>;

    /// Whether Plex is scanning any library now. A refresh sent meanwhile can
    /// be lost although Plex accepts it. The error must not contain the token.
    fn scanning(&self) -> Result<bool, String> {
        Ok(false)
    }
}

/// Whether a `/activities` JSON answer lists a library scan.
pub fn parse_scanning(body: &str) -> Result<bool, String> {
    let value: serde_json::Value =
        serde_json::from_str(body).map_err(|error| format!("Plex answer is not JSON: {error}"))?;
    let container = value
        .get("MediaContainer")
        .ok_or("Plex answer has no MediaContainer")?;
    Ok(container
        .get("Activity")
        .and_then(|a| a.as_array())
        .into_iter()
        .flatten()
        .any(|a| a.get("type").and_then(|t| t.as_str()) == Some("library.update.section")))
}

/// The real sender (blocking; call from `spawn_blocking`).
pub struct HttpPlex {
    agent: ureq::Agent,
    base_url: String,
    token: String,
}

impl HttpPlex {
    pub fn new(config: &PlexConfig) -> Self {
        let agent = ureq::Agent::config_builder()
            .timeout_global(Some(config.timeout))
            .http_status_as_error(true)
            .build()
            .into();
        HttpPlex {
            agent,
            base_url: config.base_url.clone(),
            token: config.token.clone(),
        }
    }
}

impl HttpPlex {
    pub(crate) fn agent(&self) -> &ureq::Agent {
        &self.agent
    }

    pub(crate) fn base_url(&self) -> &str {
        &self.base_url
    }

    pub(crate) fn token(&self) -> &str {
        &self.token
    }
}

impl PlexSender for HttpPlex {
    fn refresh(&self, section: u64, plex_path: &str) -> Result<(), String> {
        let url = format!(
            "{}/library/sections/{section}/refresh?path={}",
            self.base_url,
            urlencode(plex_path)
        );
        match self
            .agent
            .get(&url)
            .header("X-Plex-Token", &self.token)
            .call()
        {
            Ok(_) => Ok(()),
            Err(ureq::Error::StatusCode(code)) => Err(format!("Plex answered HTTP {code}")),
            Err(error) => Err(error.to_string().replace(&self.token, "<token>")),
        }
    }

    fn scanning(&self) -> Result<bool, String> {
        let mut response = self
            .agent
            .get(format!("{}/activities", self.base_url))
            .header("X-Plex-Token", &self.token)
            .header("Accept", "application/json")
            .call()
            .map_err(|error| match error {
                ureq::Error::StatusCode(code) => format!("Plex answered HTTP {code}"),
                error => error.to_string().replace(&self.token, "<token>"),
            })?;
        let body = response
            .body_mut()
            .read_to_string()
            .map_err(|error| error.to_string().replace(&self.token, "<token>"))?;
        parse_scanning(&body)
    }
}

struct Entry {
    section: u64,
    plex_path: String,
    /// When the folder was first queued (delay counts from here).
    first: Duration,
    /// When it was last queued (debounce counts from here).
    last: Duration,
    /// Not before this, after a failed attempt.
    not_before: Duration,
    attempts: u32,
    /// Held back by a Plex scan. A change made meanwhile may still be hidden by
    /// the consumer's dir cache, so the full delay then counts from `last`.
    held: bool,
}

impl Entry {
    /// How long the folder must go without being queued again.
    fn quiet(&self, config: &PlexConfig) -> Duration {
        // Only a change after the first queueing can be newer than the delay.
        if self.held && self.last > self.first {
            config.debounce.max(config.delay)
        } else {
            config.debounce
        }
    }
}

/// What one [`RefreshQueue::run_due`] pass did.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct RefreshReport {
    pub sent: usize,
    pub retrying: usize,
    pub dropped: usize,
    /// Due folders kept waiting because Plex is scanning a library.
    pub held: usize,
}

/// Folders waiting to be refreshed.
pub struct RefreshQueue {
    config: PlexConfig,
    clock: Arc<dyn Clock>,
    sender: Arc<dyn PlexSender>,
    pending: Mutex<HashMap<String, Entry>>,
    /// Whether the last pass held due folders back (logged on change only).
    holding: AtomicBool,
}

impl RefreshQueue {
    pub fn new(config: PlexConfig, clock: Arc<dyn Clock>, sender: Arc<dyn PlexSender>) -> Self {
        RefreshQueue {
            config,
            clock,
            sender,
            pending: Mutex::new(HashMap::new()),
            holding: AtomicBool::new(false),
        }
    }

    /// The real clock and HTTP sender.
    pub fn from_config(config: PlexConfig) -> Self {
        let sender = Arc::new(HttpPlex::new(&config));
        Self::new(config, Arc::new(SystemClock::new()), sender)
    }

    /// Queue the folder holding catalogue `path`. Queuing a folder already
    /// waiting only restarts its debounce.
    pub fn queue(&self, path: &str) {
        let Some((folder, section, plex_path)) = self.config.map(path) else {
            return;
        };
        let now = self.clock.now();
        let mut pending = self.pending.lock().unwrap_or_else(|e| e.into_inner());
        pending
            .entry(folder)
            .and_modify(|entry| entry.last = now)
            .or_insert(Entry {
                section,
                plex_path,
                first: now,
                last: now,
                not_before: Duration::ZERO,
                attempts: 0,
                held: false,
            });
    }

    /// Whether `folder` (as [`PlexConfig::map`] names it) is waiting.
    pub fn contains(&self, folder: &str) -> bool {
        self.pending
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .contains_key(folder)
    }

    /// Folders waiting.
    pub fn len(&self) -> usize {
        self.pending.lock().unwrap_or_else(|e| e.into_inner()).len()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Whether Plex is scanning, so due folders must wait. If Plex cannot say,
    /// send anyway, as a Plex without `/activities` must still get refreshes;
    /// the reconcile pass finds a new title lost that way (not a new episode).
    async fn hold(&self, due: usize) -> bool {
        let sender = Arc::clone(&self.sender);
        let scanning = tokio::task::spawn_blocking(move || sender.scanning())
            .await
            .unwrap_or_else(|error| Err(format!("activities task failed: {error}")))
            .unwrap_or_else(|error| {
                log::warn!("nzbvfs-ready: plex refresh cannot read Plex activities: {error}");
                false
            });
        if self.holding.swap(scanning, Ordering::Relaxed) != scanning {
            if scanning {
                log::info!(
                    "nzbvfs-ready: plex refresh holding due={due}: Plex is scanning a library"
                );
            } else {
                log::info!("nzbvfs-ready: plex refresh resuming due={due}");
            }
        }
        scanning
    }

    /// Send every folder whose delay and debounce have passed, once each,
    /// unless Plex is scanning a library: then they all stay queued.
    pub async fn run_due(&self) -> RefreshReport {
        let now = self.clock.now();
        let due: Vec<(String, u64, String)> = {
            let pending = self.pending.lock().unwrap_or_else(|e| e.into_inner());
            let mut due: Vec<_> = pending
                .iter()
                .filter(|(_, e)| {
                    now >= e.first + self.config.delay
                        && now >= e.last + e.quiet(&self.config)
                        && now >= e.not_before
                })
                .map(|(folder, e)| (folder.clone(), e.section, e.plex_path.clone()))
                .collect();
            due.sort();
            due
        };
        let mut report = RefreshReport::default();
        if due.is_empty() {
            return report;
        }
        if self.hold(due.len()).await {
            report.held = due.len();
            let mut pending = self.pending.lock().unwrap_or_else(|e| e.into_inner());
            for (folder, _, _) in &due {
                if let Some(entry) = pending.get_mut(folder) {
                    entry.held = true;
                }
            }
            return report;
        }
        for (folder, section, plex_path) in due {
            let sender = Arc::clone(&self.sender);
            let path = plex_path.clone();
            let result = tokio::task::spawn_blocking(move || sender.refresh(section, &path))
                .await
                .unwrap_or_else(|error| Err(format!("refresh task failed: {error}")));
            let mut pending = self.pending.lock().unwrap_or_else(|e| e.into_inner());
            match result {
                Ok(()) => {
                    pending.remove(&folder);
                    report.sent += 1;
                    log::info!("nzbvfs-ready: plex refresh section={section} path={plex_path:?}");
                }
                Err(error) => {
                    let Some(entry) = pending.get_mut(&folder) else {
                        continue;
                    };
                    entry.attempts += 1;
                    if entry.attempts >= self.config.max_attempts {
                        let attempts = entry.attempts;
                        pending.remove(&folder);
                        report.dropped += 1;
                        log::warn!(
                            "nzbvfs-ready: plex refresh path={plex_path:?} given up after {attempts} attempts: {error}"
                        );
                    } else {
                        entry.not_before = now + self.config.retry_delay;
                        report.retrying += 1;
                        log::warn!(
                            "nzbvfs-ready: plex refresh path={plex_path:?} failed (attempt {}), will retry: {error}",
                            entry.attempts
                        );
                    }
                }
            }
        }
        report
    }

    /// Run [`run_due`](Self::run_due) every `tick`, forever.
    pub async fn run(self: Arc<Self>, tick: Duration) {
        loop {
            tokio::time::sleep(tick).await;
            self.run_due().await;
        }
    }
}
