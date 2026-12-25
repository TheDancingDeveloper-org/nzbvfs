//! The SABnzbd-compatible API: request parsing, the mode handlers, and the
//! catalogue-derived queue and history.
//!
//! The catalogue is the only job store. A release's rows share a `sab_nzo_id`;
//! a `pending` row is a queue slot, a `ready` row is a completed history slot,
//! and a `failed` row is a failed one. Nothing is held in a second in-memory
//! table, so a restart keeps every job SAB had.

use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use nzbvfs_catalog::{Catalog, Member, MirrorArr, NewMember, RepairJobState, State};
use nzbvfs_engine::audit::{self, AuditStore, HealthState};
use nzbvfs_engine::completeness::{self, Verdict};
use nzbvfs_engine::{ByteSource, Engine, OpenError, Release, RepairFailure, RepairState};
use nzbvfs_nzb::Nzb;
use serde_json::{Value, json};
use tokio::net::TcpListener;
use tokio::sync::watch;

use crate::http::{Handler, Request, Response};
use crate::{http, multipart, xml};

#[path = "ui.rs"]
mod ui;
pub use ui::{EpisodeOwner, SyncSnapshot, SyncViewFn};
#[path = "web.rs"]
pub mod web;

/// The SAB version Sonarr's version regex parses. Sonarr requires >= 0.7.0 and
/// uses the version only to gate legacy paths; 5.0.4 keeps those paths off.
pub const VERSION: &str = "5.0.4";

const MEBI: f64 = 1024.0 * 1024.0;
const MSG_NO_VALUE: &str = "expects one parameter";
const MSG_NOT_IMPLEMENTED: &str = "not implemented";
const MSG_APIKEY_INCORRECT: &str = "API Key Incorrect";
const MSG_APIKEY_REQUIRED: &str = "API Key Required";
/// The playability auditor's publication (WI-4450).
const HEALTH_MEMBERS_PATH: &str = "/api/health/members";
const HEALTH_STATES: [&str; 6] = [
    "unchecked",
    "healthy",
    "degraded",
    "suspect",
    "unplayable",
    "unrecoverable",
];

/// One SAB category. `dir` is relative to `complete_dir`; empty means the
/// release directory sits directly under `complete_dir`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Category {
    pub name: String,
    pub dir: String,
    pub pp: String,
    pub script: String,
    pub priority: i64,
}

impl Category {
    pub fn new(name: impl Into<String>, dir: impl Into<String>) -> Self {
        Category {
            name: name.into(),
            dir: dir.into(),
            pp: "3".into(),
            script: "None".into(),
            priority: 0,
        }
    }
}

/// What `/health` says about the provider pool.
#[derive(Clone, Debug)]
pub struct PoolHealth {
    pub servers: usize,
    pub state: String,
}

/// What `/health` says about the decoded-segment cache.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct CacheHealth {
    pub used_bytes: u64,
    pub budget_bytes: u64,
}

/// Everything the service needs that is not a catalogue or an engine.
#[derive(Clone, Debug)]
pub struct SabConfig {
    /// The API key Sonarr sends as `apikey`. It is never logged.
    pub api_key: String,
    /// `misc.complete_dir`: an absolute path *on the mount*. It is what SAB
    /// reports as `storage`, so it must keep the mount prefix the *arr sees.
    pub complete_dir: String,
    /// The host path `/health` stats to prove the mount is there, and the
    /// prefix a catalogue path must not carry.
    pub mount_path: PathBuf,
    pub categories: Vec<Category>,
    pub pool: PoolHealth,
}

impl SabConfig {
    /// The default category, which SAB always has.
    pub fn default_category(&self) -> Category {
        self.categories
            .iter()
            .find(|category| category.name == "*")
            .cloned()
            .unwrap_or_else(|| Category::new("*", ""))
    }

    /// `complete_dir` in the catalogue's own namespace. The filesystem serves
    /// the mount root as `/`, so a catalogue row never carries the host mount
    /// prefix; a row that did would be invisible to both `readdir` and `stat`.
    pub fn catalog_complete_dir(&self) -> String {
        let mount = self.mount_path.to_string_lossy();
        let mount = mount.trim_end_matches('/');
        if mount.is_empty() || mount == "/" {
            return self.complete_dir.clone();
        }
        let dir = self.complete_dir.trim_end_matches('/');
        if dir == mount {
            return "/".to_string();
        }
        match dir.strip_prefix(mount) {
            Some(rest) if rest.starts_with('/') => rest.to_string(),
            _ => self.complete_dir.clone(),
        }
    }

    fn category(&self, requested: Option<&str>) -> Category {
        let requested = requested.unwrap_or("").trim();
        if requested.is_empty() || requested == "*" {
            return self.default_category();
        }
        self.categories
            .iter()
            .find(|category| category.name == requested)
            .cloned()
            .unwrap_or_else(|| self.default_category())
    }
}

#[derive(Default)]
struct Counters {
    requests: AtomicU64,
    opens: AtomicU64,
    failures: AtomicU64,
    bytes_served: AtomicU64,
    /// Jobs in `run_open` now: opening, or STAT-checking their articles.
    intake_active: AtomicU64,
    /// Jobs known to the service that have not started yet (a resume waiting
    /// for one of its bounded slots).
    intake_queue: AtomicU64,
}

/// Holds one `intake_active` count for the life of an intake run.
struct ActiveIntake<'a>(&'a AtomicU64);

impl<'a> ActiveIntake<'a> {
    fn new(gauge: &'a AtomicU64) -> Self {
        gauge.fetch_add(1, Ordering::Relaxed);
        ActiveIntake(gauge)
    }
}

impl Drop for ActiveIntake<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::Relaxed);
    }
}

/// Holds one nzo id in the service's running set for the life of its intake
/// task, so a job is never driven twice (a second `resume_pending`, or a
/// resume racing an `enqueue`). Released on drop, finished or panicked.
struct RunningClaim {
    set: Arc<Mutex<HashSet<String>>>,
    nzo_id: String,
}

impl RunningClaim {
    /// `None` when the job is already running.
    fn claim(set: &Arc<Mutex<HashSet<String>>>, nzo_id: &str) -> Option<Self> {
        let fresh = set
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(nzo_id.to_string());
        fresh.then(|| RunningClaim {
            set: Arc::clone(set),
            nzo_id: nzo_id.to_string(),
        })
    }
}

impl Drop for RunningClaim {
    fn drop(&mut self) {
        self.set
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(&self.nzo_id);
    }
}

/// How often an intake job logs its progress while it STATs.
const INTAKE_PROGRESS_EVERY: Duration = Duration::from_secs(30);

/// How long a background repair waits for a busy session (a play-time repair)
/// before it tries again, and how many times it does.
const REPAIR_BUSY_WAIT: Duration = Duration::from_secs(60 * 60);
const REPAIR_BUSY_ROUNDS: u32 = 3;
/// The hourly repair block budget refills over this window; a repair it
/// refused is retried after it.
const REPAIR_BUDGET_WINDOW: Duration = Duration::from_secs(60 * 60);
/// Budget retries one task makes before it leaves the job queued for the next
/// resume.
const REPAIR_BUDGET_ROUNDS: u32 = 3;
/// Test override of `REPAIR_BUDGET_WINDOW`, in milliseconds; 0 means the real one.
static BUDGET_WINDOW_MS_OVERRIDE: AtomicU64 = AtomicU64::new(0);

fn budget_window() -> Duration {
    match BUDGET_WINDOW_MS_OVERRIDE.load(Ordering::Relaxed) {
        0 => REPAIR_BUDGET_WINDOW,
        ms => Duration::from_millis(ms),
    }
}

/// Test hook: shorten the wait before a budget-refused repair is retried.
#[doc(hidden)]
pub fn set_repair_budget_window_ms(ms: u64) {
    BUDGET_WINDOW_MS_OVERRIDE.store(ms, Ordering::Relaxed);
}

static RECHECK_PANIC_ID: std::sync::Mutex<Option<String>> = std::sync::Mutex::new(None);

/// Test hook: make the re-check of this release panic.
#[doc(hidden)]
pub fn set_recheck_panic_for(id: Option<&str>) {
    if let Ok(mut slot) = RECHECK_PANIC_ID.lock() {
        *slot = id.map(str::to_string);
    }
}

/// Forgets a release from the suspect queue when its re-check ends, however
/// it ends.
struct RecheckGuard<S: ByteSource> {
    engine: Arc<Engine<S>>,
    nzo_id: String,
}

impl<S: ByteSource> Drop for RecheckGuard<S> {
    fn drop(&mut self) {
        self.engine.finish_recheck(&self.nzo_id);
    }
}

/// How many resumed jobs run at once after a restart.
pub const RESUME_CONCURRENCY: usize = 12;

/// How long `/health` waits for the mount stat before it calls the mount
/// unhealthy. A live mount answers in microseconds. Tests shorten it with
/// `SabService::with_mount_probe_timeout`.
const MOUNT_PROBE_TIMEOUT: Duration = Duration::from_secs(2);

/// The first wait of an intake open retry; tests shorten it with
/// `SabService::with_open_retry_base`.
const OPEN_RETRY_BASE: Duration = Duration::from_secs(1);

/// The wait before the next try of an intake open that met a transient
/// answer: `base` (1 s) doubling to a cap of 60 `base`s, with the clock's
/// sub-second part as jitter so jobs added together do not retry in step.
fn open_retry_wait(base: Duration, attempt: u32) -> Duration {
    let ceiling = base
        .saturating_mul(1u32.checked_shl(attempt.min(6)).unwrap_or(64))
        .min(base.saturating_mul(60));
    let jitter = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.subsec_millis())
        .unwrap_or(0);
    ceiling / 2 + (ceiling / 2) / 1000 * jitter
}

/// The slot holding the one mount probe that may be outstanding. A probe
/// that never returns (a hung FUSE session) keeps the slot, so later
/// `/health` calls wait on it instead of parking another thread.
type ProbeSlot = Arc<Mutex<Option<watch::Receiver<Option<bool>>>>>;

/// The mount check `/health` runs: whether the path is a live mount.
pub type MountProbe = Arc<dyn Fn(&Path) -> bool + Send + Sync>;

/// Stats the mount path; the default is a directory stat.
fn stat_is_dir(path: &Path) -> bool {
    std::fs::metadata(path)
        .map(|metadata| metadata.is_dir())
        .unwrap_or(false)
}

struct Inner<S: ByteSource> {
    config: SabConfig,
    catalog: Catalog,
    engine: Arc<Engine<S>>,
    paused: AtomicBool,
    sync_enabled: OnceLock<bool>,
    sync_view: OnceLock<ui::SyncViewFn>,
    /// The library import behind the Sync API (WI-4946); unset answers 503.
    sync_import: OnceLock<Arc<dyn SyncImport>>,
    /// True while an import run is in flight, so two runs never overlap.
    import_running: AtomicBool,
    settings: OnceLock<crate::settings::SettingsResolver>,
    history_update: AtomicI64,
    cache_probe: OnceLock<Arc<dyn Fn() -> CacheHealth + Send + Sync>>,
    mount_probe: OnceLock<MountProbe>,
    mount_slot: ProbeSlot,
    counters: Counters,
    intake_concurrency: OnceLock<usize>,
    open_retry_base: OnceLock<Duration>,
    mount_probe_timeout: OnceLock<Duration>,
    /// The Setup page's provider test: deadline, last start, last result.
    provider_test_timeout: OnceLock<Duration>,
    provider_test_started: Mutex<Option<Instant>>,
    provider_test_result: Mutex<Option<(i64, bool, String)>>,
    /// The last call that carried the right API key: when, and the client's
    /// `User-Agent` (cleaned). The Setup page's "connected" confirmation.
    arr_seen: Mutex<Option<(i64, String)>>,
    /// nzo ids whose intake task is alive (see [`RunningClaim`]).
    running: Arc<Mutex<HashSet<String>>>,
    /// nzo ids whose background repair task is alive, so a repair is never
    /// driven twice (a restart re-drive racing the intake that queued it).
    repairing: Arc<Mutex<HashSet<String>>>,
}

/// The API service. Cheap to clone; every clone shares one catalogue, engine
/// and set of counters.
pub struct SabService<S: ByteSource> {
    inner: Arc<Inner<S>>,
}

impl<S: ByteSource> Clone for SabService<S> {
    fn clone(&self) -> Self {
        SabService {
            inner: Arc::clone(&self.inner),
        }
    }
}

impl<S: ByteSource + 'static> SabService<S> {
    pub fn new(config: SabConfig, catalog: Catalog, engine: Arc<Engine<S>>) -> Self {
        SabService {
            inner: Arc::new(Inner {
                config,
                catalog,
                engine,
                paused: AtomicBool::new(false),
                sync_enabled: OnceLock::new(),
                sync_view: OnceLock::new(),
                sync_import: OnceLock::new(),
                import_running: AtomicBool::new(false),
                settings: OnceLock::new(),
                history_update: AtomicI64::new(1),
                cache_probe: OnceLock::new(),
                mount_probe: OnceLock::new(),
                mount_slot: Arc::new(Mutex::new(None)),
                counters: Counters::default(),
                intake_concurrency: OnceLock::new(),
                open_retry_base: OnceLock::new(),
                mount_probe_timeout: OnceLock::new(),
                provider_test_timeout: OnceLock::new(),
                provider_test_started: Mutex::new(None),
                provider_test_result: Mutex::new(None),
                arr_seen: Mutex::new(None),
                running: Arc::new(Mutex::new(HashSet::new())),
                repairing: Arc::new(Mutex::new(HashSet::new())),
            }),
        }
    }

    /// The engine this service opens releases with.
    pub fn engine(&self) -> &Arc<Engine<S>> {
        &self.inner.engine
    }

    /// How many STATs the intake completeness check keeps in flight. Set it
    /// from the connection budget; the default is deliberately small.
    pub fn with_intake_concurrency(self, concurrency: usize) -> Self {
        let _ = self.inner.intake_concurrency.set(concurrency.max(1));
        self
    }

    /// The first wait before an intake open is retried after a transient
    /// answer (default 1 s). Tests shorten it so back-off runs in
    /// milliseconds; the doubling and cap scale with it.
    pub fn with_open_retry_base(self, base: Duration) -> Self {
        let _ = self.inner.open_retry_base.set(base);
        self
    }

    /// How long `/health` waits for the mount stat before it calls the mount
    /// unhealthy (default 2 s). Tests shorten it so a hung probe times out in
    /// milliseconds.
    pub fn with_mount_probe_timeout(self, timeout: Duration) -> Self {
        let _ = self.inner.mount_probe_timeout.set(timeout);
        self
    }

    /// Wire the segment cache's fill into `/health`. Called before serving.
    pub fn with_cache_probe(self, probe: Arc<dyn Fn() -> CacheHealth + Send + Sync>) -> Self {
        let _ = self.inner.cache_probe.set(probe);
        self
    }

    /// Replace the mount check `/health` runs (a directory stat by default).
    /// Lets a test block the probe the way a hung FUSE session would.
    pub fn with_mount_probe(self, probe: MountProbe) -> Self {
        let _ = self.inner.mount_probe.set(probe);
        self
    }

    pub async fn serve(self: Arc<Self>, listener: TcpListener) -> std::io::Result<()> {
        // GitHub #54: jobs left pending by the last process get a task again.
        self.resume_pending(RESUME_CONCURRENCY);
        self.resume_repairs(RESUME_CONCURRENCY);
        http::serve(listener, self).await
    }

    async fn dispatch(&self, request: &Request) -> Response {
        self.inner.counters.requests.fetch_add(1, Ordering::Relaxed);
        let response = if request.path == "/health" {
            self.health().await
        } else if request.path == "/metrics" {
            self.metrics()
        } else if request.path.starts_with("/api/ui/") {
            self.ui(request).await
        } else if let Some(page) = self.web(request).await {
            page
        } else if request.path == HEALTH_MEMBERS_PATH {
            self.health_members(request)
        } else {
            self.api(request).await
        };
        self.inner
            .counters
            .bytes_served
            .fetch_add(response.body.len() as u64, Ordering::Relaxed);
        response
    }

    /// Route one `api` call. Auth failures are HTTP 200 with SAB's error body:
    /// Sonarr only reads the body, and a 4xx is reported as "unable to
    /// connect", hiding the actual cause from TestAuthentication.
    async fn api(&self, request: &Request) -> Response {
        let xml_output = wants_xml(request);
        let mode = request.param("mode").unwrap_or("");
        if !matches!(mode, "version" | "auth") {
            match request.param("apikey") {
                None | Some("") => return sab_error(xml_output, MSG_APIKEY_REQUIRED),
                Some(key) if !constant_eq(key, &self.inner.config.api_key) => {
                    return sab_error(xml_output, MSG_APIKEY_INCORRECT);
                }
                Some(_) => self.note_arr_call(request),
            }
        }
        match self.call(mode, request).await {
            Ok((root, data)) => respond(xml_output, root, &data),
            Err(message) => sab_error(xml_output, &message),
        }
    }

    async fn call(&self, mode: &str, request: &Request) -> Result<(&'static str, Value), String> {
        match mode {
            "version" => Ok(("version", json!(VERSION))),
            "get_config" => Ok(("config", self.get_config())),
            "queue" => {
                if request.param("name") == Some("delete") {
                    Ok(("", self.queue_delete(request)?))
                } else {
                    Ok(("queue", self.queue(request)))
                }
            }
            "history" => {
                if request.param("name") == Some("delete") {
                    Ok(("", self.history_delete(request)?))
                } else {
                    Ok(("history", self.history(request)))
                }
            }
            "addfile" => self.addfile(request).await,
            "addurl" => self.addurl(request).await,
            "fullstatus" => Ok(("status", self.fullstatus())),
            "pause" => {
                self.set_paused(true);
                Ok(("", json!({"status": true})))
            }
            "resume" => {
                self.set_paused(false);
                Ok(("", json!({"status": true})))
            }
            "auth" => Ok(("auth", json!("apikey"))),
            _ => Err(MSG_NOT_IMPLEMENTED.into()),
        }
    }

    // ---------------------------------------------------------------- config

    fn get_config(&self) -> Value {
        let categories: Vec<Value> = self
            .inner
            .config
            .categories
            .iter()
            .enumerate()
            .map(|(order, category)| {
                json!({
                    "name": category.name,
                    "order": order,
                    "pp": category.pp,
                    "script": category.script,
                    "dir": category.dir,
                    "newzbin": "",
                    "priority": category.priority,
                })
            })
            .collect();

        json!({
            "misc": {
                "complete_dir": self.inner.config.complete_dir,
                "pre_check": false,
                // Sorting is off, so Sonarr's sorting warnings stay quiet.
                "tv_categories": [""],
                "enable_tv_sorting": false,
                "movie_categories": [""],
                "enable_movie_sorting": false,
                "date_categories": [""],
                "enable_date_sorting": false,
                // "all" is the one value that never flags a retention warning.
                "history_retention": "0",
                "history_retention_option": "all",
                "history_retention_number": 0,
            },
            "categories": categories,
            "servers": [],
            "sorters": [],
        })
    }

    fn fullstatus(&self) -> Value {
        json!({
            "completedir": self.inner.config.complete_dir,
            "paused": self.inner.paused.load(Ordering::Relaxed),
            "version": VERSION,
            "uptime": "0:00:00",
            "speedlimit": "0",
            "speedlimit_abs": "",
            "have_quota": false,
            "quota": "",
            "left_quota": "",
            "kbpersec": "0.00",
            "diskspace1": "0",
            "diskspace1_norm": "0 B",
        })
    }

    // ----------------------------------------------------------------- queue

    fn queue(&self, request: &Request) -> Value {
        let paused = self.inner.paused.load(Ordering::Relaxed);
        let groups = self.groups();
        let categories = request.list("cat");
        let categories = if categories.is_empty() {
            request.list("category")
        } else {
            categories
        };
        let nzo_ids = request.list("nzo_ids");
        let statuses = request.list("status");

        let mut slots = Vec::new();
        let mut total_bytes = 0u64;
        for (nzo_id, rows) in &groups {
            if rows.iter().all(|row| row.state != State::Pending) {
                continue;
            }
            let category = rows[0].category.clone().unwrap_or_else(|| "*".into());
            if !categories.is_empty() && !categories.iter().any(|wanted| wanted == &category) {
                continue;
            }
            if !nzo_ids.is_empty() && !nzo_ids.iter().any(|wanted| wanted == nzo_id) {
                continue;
            }
            let status = slot_status(paused, self.inner.engine.repair_state(nzo_id));
            if !statuses.is_empty() && !statuses.iter().any(|wanted| wanted == status) {
                continue;
            }
            let bytes = nzb_total(&rows[0]);
            total_bytes = total_bytes.saturating_add(bytes);
            let (release, _) = self.release_of(&rows[0]);
            let size = megabytes(bytes);
            let priority = priority_name();
            slots.push(json!({
                "status": status,
                "index": slots.len(),
                "timeleft": "0:00:00",
                "mb": size,
                "mbleft": size,
                "filename": release,
                "priority": priority,
                "cat": category,
                "percentage": "0",
                "nzo_id": nzo_id,
                "time_added": rows[0].mtime,
                "script": "None",
                "size": size_label(bytes),
                "sizeleft": size_label(bytes),
                "mbmissing": "0.00",
                "unpackopts": "3",
                "labels": [],
                "password": "",
            }));
        }

        // SABnzbd's queue is first-in, first-out: the oldest pending job is
        // index 0. Keep that order, then renumber so `index` matches it.
        slots.sort_by(|a, b| {
            a["time_added"]
                .as_i64()
                .cmp(&b["time_added"].as_i64())
                .then_with(|| a["nzo_id"].as_str().cmp(&b["nzo_id"].as_str()))
        });
        for (position, slot) in slots.iter_mut().enumerate() {
            slot["index"] = json!(position);
        }
        let start = unsigned_param(request, "start");
        let limit = unsigned_param(request, "limit");
        let matched = slots.len();
        let page: Vec<Value> = if limit == 0 {
            slots.into_iter().skip(start).collect()
        } else {
            slots.into_iter().skip(start).take(limit).collect()
        };
        let status = if paused {
            "Paused"
        } else if page.is_empty() {
            "Idle"
        } else {
            "Downloading"
        };
        json!({
            "paused": paused,
            "slots": page,
            "mb": megabytes(total_bytes),
            "mbleft": megabytes(total_bytes),
            "noofslots": matched,
            "noofslots_total": matched,
            "start": start,
            "limit": limit,
            "finish": start.saturating_add(limit),
            "status": status,
            "speed": "0 B/s",
            "kbpersec": "0.00",
            "timeleft": "0:00:00",
            "version": VERSION,
        })
    }

    fn queue_delete(&self, request: &Request) -> Result<Value, String> {
        let value = request.param("value").unwrap_or("");
        if value.is_empty() {
            return Err(MSG_NO_VALUE.into());
        }
        let wanted = if value.eq_ignore_ascii_case("all") {
            None
        } else {
            Some(
                value
                    .split(',')
                    .map(str::trim)
                    .filter(|id| !id.is_empty())
                    .collect::<Vec<_>>(),
            )
        };

        let groups = self.groups();
        let mut removed = Vec::new();
        for (nzo_id, rows) in &groups {
            if rows.iter().all(|row| row.state != State::Pending) {
                continue;
            }
            if let Some(wanted) = &wanted
                && !wanted.iter().any(|id| id == nzo_id)
            {
                continue;
            }
            if self
                .inner
                .catalog
                .delete_nzo(nzo_id)
                .map_err(|error| error.to_string())?
                > 0
            {
                removed.push(nzo_id.clone());
            }
        }
        self.bump_history();
        Ok(json!({"status": !removed.is_empty(), "nzo_ids": removed}))
    }

    // --------------------------------------------------------------- history

    fn history(&self, request: &Request) -> Value {
        let current = self.inner.history_update.load(Ordering::Relaxed);
        if request
            .param("last_history_update")
            .and_then(|value| value.parse::<i64>().ok())
            == Some(current)
        {
            return Value::Bool(false);
        }

        let failed_only = bool_param(request, "failed_only");
        let nzo_ids = request.list("nzo_ids");
        let statuses = request.list("status");
        let categories = {
            let cat = request.list("cat");
            if cat.is_empty() {
                request.list("category")
            } else {
                cat
            }
        };
        let forgotten = self.inner.catalog.forgotten_nzos().unwrap_or_default();

        let mut slots = Vec::new();
        for (nzo_id, rows) in self.groups() {
            if forgotten.contains(&nzo_id) {
                continue;
            }
            let pending = rows.iter().any(|row| row.state == State::Pending);
            if pending {
                continue;
            }
            let failed = rows.iter().all(|row| row.state == State::Failed);
            let status = if failed { "Failed" } else { "Completed" };
            if failed_only && !failed {
                continue;
            }
            if !nzo_ids.is_empty() && !nzo_ids.iter().any(|wanted| wanted == &nzo_id) {
                continue;
            }
            if !statuses.is_empty() && !statuses.iter().any(|wanted| wanted == status) {
                continue;
            }
            let category = rows[0].category.clone().unwrap_or_else(|| "*".into());
            if !categories.is_empty() && !categories.iter().any(|wanted| wanted == &category) {
                continue;
            }
            let (release, storage) = self.release_of(&rows[0]);
            // A job whose every member has left its release directory was
            // imported (Sonarr moves the files into /library). SABnzbd drops
            // such a job from history once the *arr has taken it, and Sonarr
            // treats a job that vanished from the client as done. Reporting a
            // storage dir that no longer exists makes it retry forever with
            // "No files found are eligible for import".
            if !failed && !rows.iter().any(|row| self.in_place(row, &storage)) {
                continue;
            }
            let bytes = if failed {
                nzb_total(&rows[0])
            } else {
                rows.iter()
                    .filter(|row| row.state == State::Ready)
                    .map(|row| row.size)
                    .sum()
            };
            let error = if failed {
                rows.iter()
                    .find_map(|row| row.error.clone())
                    .unwrap_or_else(|| "download failed".into())
            } else {
                String::new()
            };
            slots.push(json!({
                "fail_message": error,
                "bytes": bytes,
                "category": category,
                "nzb_name": format!("{release}.nzb"),
                "download_time": 0,
                "storage": storage,
                "status": status,
                "nzo_id": nzo_id,
                "name": release,
                "size": size_label(bytes),
                "completed": rows.iter().map(|row| row.mtime).max().unwrap_or(0),
                "action_line": "",
                "script": "None",
                "script_line": "",
                "unpackopts": "3",
                "pp": "3",
            }));
        }

        // SABnzbd lists history newest-first. Sonarr and Radarr read only the
        // first page, so the order must be fixed before start/limit applies.
        slots.sort_by(|a, b| {
            b["completed"]
                .as_i64()
                .cmp(&a["completed"].as_i64())
                .then_with(|| a["nzo_id"].as_str().cmp(&b["nzo_id"].as_str()))
        });
        let start = unsigned_param(request, "start");
        let limit = unsigned_param(request, "limit");
        let matched = slots.len();
        let limit = if limit == 0 { matched.max(1) } else { limit };
        let page: Vec<Value> = slots.into_iter().skip(start).take(limit).collect();
        json!({
            "slots": page,
            "ppslots": [],
            "noofslots": matched,
            "last_history_update": current,
            "version": VERSION,
            "total_size": "0 B",
            "month_size": "0 B",
            "week_size": "0 B",
            "day_size": "0 B",
        })
    }

    fn history_delete(&self, request: &Request) -> Result<Value, String> {
        let value = request.param("value").unwrap_or("");
        if value.is_empty() {
            return Err(MSG_NO_VALUE.into());
        }
        let archive = request.param("archive") != Some("0");
        let groups = self.groups();

        let mut targets: Vec<String> = Vec::new();
        if value.eq_ignore_ascii_case("all")
            || value.eq_ignore_ascii_case("failed")
            || value.eq_ignore_ascii_case("completed")
        {
            let special = value.to_ascii_lowercase();
            for (nzo_id, rows) in &groups {
                let pending = rows.iter().any(|row| row.state == State::Pending);
                if pending {
                    continue;
                }
                let failed = rows.iter().all(|row| row.state == State::Failed);
                let wanted = match special.as_str() {
                    "all" => true,
                    "failed" => failed,
                    "completed" => !failed,
                    _ => false,
                };
                if wanted {
                    targets.push(nzo_id.clone());
                }
            }
        } else {
            targets.extend(
                value
                    .split(',')
                    .map(str::trim)
                    .filter(|id| !id.is_empty())
                    .map(str::to_string),
            );
        }

        for nzo_id in &targets {
            let rows = groups.get(nzo_id).cloned().unwrap_or_default();
            let failed = !rows.is_empty() && rows.iter().all(|row| row.state == State::Failed);
            if failed {
                // A failed job has no published files. `archive=1` keeps its
                // history entry hidden; `archive=0` removes the rows as well.
                if archive {
                    self.inner
                        .catalog
                        .forget_nzo(nzo_id, unix_now())
                        .map_err(|error| error.to_string())?;
                } else {
                    self.inner
                        .catalog
                        .delete_nzo(nzo_id)
                        .map_err(|error| error.to_string())?;
                    self.inner.engine.finish_recheck(nzo_id);
                }
            } else {
                // A completed job's members are the files Plex reads. SAB's
                // `del_files` would delete them; the design (§3.5) keeps them,
                // so only the history view is hidden.
                self.inner
                    .catalog
                    .forget_nzo(nzo_id, unix_now())
                    .map_err(|error| error.to_string())?;
            }
        }
        self.bump_history();
        Ok(json!({"status": true}))
    }

    // ----------------------------------------------------------------- intake

    async fn addfile(&self, request: &Request) -> Result<(&'static str, Value), String> {
        let content_type = request
            .header("content-type")
            .ok_or_else(|| MSG_NO_VALUE.to_string())?;
        let parts = multipart::parse(content_type, &request.body)?;
        let part = parts
            .iter()
            .find(|part| matches!(part.name.as_deref(), Some("name" | "nzbfile")))
            .ok_or_else(|| MSG_NO_VALUE.to_string())?;
        if part.body.is_empty() {
            return Err("no file given".into());
        }
        let name = part
            .filename
            .as_deref()
            .map(strip_nzb)
            .or_else(|| request.param("nzbname").map(strip_nzb));
        let category = request.param("cat").or_else(|| request.param("category"));
        let nzo_id = self.enqueue(part.body.clone(), name, category)?;
        Ok(("", json!({"status": true, "nzo_ids": [nzo_id]})))
    }

    async fn addurl(&self, request: &Request) -> Result<(&'static str, Value), String> {
        let url = request
            .param("name")
            .filter(|value| !value.is_empty())
            .ok_or_else(|| MSG_NO_VALUE.to_string())?
            .to_string();
        if !(url.starts_with("http://") || url.starts_with("https://")) {
            return Err("URL is not http or https".into());
        }
        let bytes = tokio::task::spawn_blocking(move || fetch_url(&url))
            .await
            .map_err(|error| error.to_string())??;
        let fallback = request
            .param("nzbname")
            .map(strip_nzb)
            .or_else(|| Some("download".into()));
        let category = request.param("cat").or_else(|| request.param("category"));
        let nzo_id = self.enqueue(bytes, fallback, category)?;
        Ok(("", json!({"status": true, "nzo_ids": [nzo_id]})))
    }

    /// Store the NZB in its pending catalogue row, reserve the release
    /// directory, and open it in the background.
    fn enqueue(
        &self,
        nzb_bytes: Vec<u8>,
        name: Option<String>,
        category: Option<&str>,
    ) -> Result<String, String> {
        let nzb =
            Nzb::parse_bytes(&nzb_bytes).map_err(|error| format!("NZB is unusable: {error}"))?;
        let nzo_id = next_nzo_id();
        let category = self.inner.config.category(category);
        let base = name
            .map(|name| sanitise_release(&name))
            .filter(|name| !name.is_empty())
            .unwrap_or_else(|| derive_release_name(&nzb));

        let prefix = join_path(&self.inner.config.catalog_complete_dir(), &[&category.dir]);
        let mut release = base.clone();
        let mut suffix = 1;
        while self
            .inner
            .catalog
            .path_in_use(&join_path(&prefix, &[&release]))
            .map_err(|error| error.to_string())?
        {
            release = format!("{base}-{suffix}");
            suffix += 1;
        }
        let release_dir = join_path(&prefix, &[&release]);
        let path = join_path(&release_dir, &[&format!(".nzo-{nzo_id}")]);
        let now = unix_now();

        let row = NewMember::new(path, nzb_bytes.clone(), 0, nzb.total_bytes(), now)
            .with_sab_nzo_id(nzo_id.clone())
            .with_category(category.name.clone())
            .with_release_name(release.clone())
            .with_storage_dir(join_path(
                &join_path(&self.inner.config.complete_dir, &[&category.dir]),
                &[&release],
            ));
        let row_id = self
            .inner
            .catalog
            .insert(&row)
            .map_err(|error| error.to_string())?;
        log::info!("nzbvfs: intake title_id={row_id} release={release}");

        // `ByteSource::fetch` is an `async fn` in a trait, so the engine's
        // open future is not guaranteed `Send`; drive it on a blocking thread
        // instead of asking `tokio::spawn` to prove something it cannot.
        let service = self.clone();
        let nzo_for_task = nzo_id.clone();
        // Paused intake holds new work unclaimed: the row stays Pending (shown
        // as paused, no claim, no blocking thread) and a resume re-dispatches it.
        if self.inner.paused.load(Ordering::Relaxed) {
            return Ok(nzo_id);
        }
        // A fresh id, but a resume may already have found the row we just
        // inserted: whoever claims it first drives it.
        let Some(claim) = RunningClaim::claim(&self.inner.running, &nzo_id) else {
            return Ok(nzo_id);
        };
        let handle = tokio::runtime::Handle::current();
        tokio::task::spawn_blocking(move || {
            let _claim = claim;
            handle.block_on(service.run_open(
                nzo_for_task,
                nzb_bytes,
                row_id,
                release_dir,
                category.name,
            ));
        });
        Ok(nzo_id)
    }

    /// Pause or resume intake. A resume re-dispatches every pending job that
    /// was held unclaimed while paused.
    pub(super) fn set_paused(&self, paused: bool) {
        self.inner.paused.store(paused, Ordering::Relaxed);
        if !paused {
            self.resume_pending(RESUME_CONCURRENCY);
        }
    }

    async fn run_open(
        &self,
        nzo_id: String,
        nzb_bytes: Vec<u8>,
        row_id: i64,
        release_dir: String,
        category: String,
    ) {
        self.inner.counters.opens.fetch_add(1, Ordering::Relaxed);
        let _active = ActiveIntake::new(&self.inner.counters.intake_active);
        let nzb = match Nzb::parse_bytes(&nzb_bytes) {
            Ok(nzb) => nzb,
            Err(error) => {
                self.finish_failed(row_id, &format!("NZB is unusable: {error}"));
                return;
            }
        };
        let release_name = name_of(&release_dir).unwrap_or("download");
        // WI-4519: a transient answer (a busy provider, a timeout, a dropped
        // connection) says nothing about the release. The job stays pending
        // and the open is asked again with backoff until it answers or the
        // job is deleted; only a content verdict fails it.
        let mut attempt = 0u32;
        let opened = loop {
            match self
                .inner
                .engine
                .open_named(&nzo_id, release_name, &nzb)
                .await
            {
                Err(OpenError::Article(error)) if error.is_transient() => {
                    if !matches!(
                        self.inner.catalog.member_by_id(row_id),
                        Ok(Some(member)) if member.state == State::Pending
                    ) {
                        return;
                    }
                    let base = self
                        .inner
                        .open_retry_base
                        .get()
                        .copied()
                        .unwrap_or(OPEN_RETRY_BASE);
                    let wait = open_retry_wait(base, attempt);
                    log::warn!(
                        "nzbvfs: intake open title_id={row_id} release={release_name} \
                         transient: {error}; retry {} in {wait:?}",
                        attempt + 1
                    );
                    tokio::time::sleep(wait).await;
                    attempt = attempt.saturating_add(1);
                }
                other => break other,
            }
        };
        match opened {
            Ok(release) => {
                let layout = release.layout().clone();
                // The job stays pending (Downloading in the queue) while every
                // article is STATed, so Sonarr waits for the verdict.
                let concurrency = self.inner.intake_concurrency.get().copied().unwrap_or(4);
                let last_log = Mutex::new(Instant::now());
                let progress = |done: usize, total: usize| {
                    let mut last = last_log.lock().unwrap_or_else(|e| e.into_inner());
                    if last.elapsed() >= INTAKE_PROGRESS_EVERY {
                        *last = Instant::now();
                        log::info!(
                            "nzbvfs: intake progress title_id={row_id} release={release_name} \
                             checked={done}/{total}"
                        );
                    }
                };
                let report = completeness::check_intake_for(
                    self.inner.engine.source().as_ref(),
                    &layout,
                    concurrency,
                    Some(&progress),
                    &self.inner.engine.stream_settings(),
                )
                .await;
                let (verdict_name, missing, recoverable) = match &report.verdict {
                    Verdict::Complete => ("complete", 0, 0),
                    Verdict::Degraded {
                        missing,
                        recoverable,
                    } => ("degraded", *missing, *recoverable),
                    Verdict::Unrecoverable { .. } => ("failed", report.counts.data_missing, 0),
                    Verdict::Inconclusive => ("inconclusive", report.counts.data_missing, 0),
                };
                nzbvfs_article::viewer::global().intake_verdict(match &report.verdict {
                    Verdict::Complete => nzbvfs_article::viewer::IntakeVerdict::Complete,
                    Verdict::Degraded { .. } => nzbvfs_article::viewer::IntakeVerdict::Degraded,
                    Verdict::Unrecoverable { .. } => {
                        nzbvfs_article::viewer::IntakeVerdict::Unrecoverable
                    }
                    Verdict::Inconclusive => nzbvfs_article::viewer::IntakeVerdict::Inconclusive,
                });
                log::info!(
                    "nzbvfs: intake check title_id={row_id} release={release_name} articles={} missing={} recoverable={} verdict={verdict_name}",
                    report.counts.articles(),
                    missing,
                    recoverable,
                );
                if let Verdict::Unrecoverable { message } = &report.verdict {
                    self.finish_failed(row_id, message);
                    return;
                }
                if let Err(error) = self.publish(
                    row_id,
                    &nzo_id,
                    &nzb_bytes,
                    &release_dir,
                    &category,
                    &layout,
                ) {
                    self.finish_failed(row_id, &error);
                } else {
                    self.record_intake_health(&nzo_id, &report);
                    self.queue_intake_repair(&nzo_id, &release, &report);
                    self.bump_history();
                }
            }
            Err(error) => self.finish_failed(row_id, &error.to_string()),
        }
    }

    /// Drain the engine's suspect-release queue (WI-4534): each release a
    /// read proved bad gets one full, unsampled completeness pass at the
    /// Intake class (never Urgent, so playback is not starved, WI-4529).
    /// Policy as WI-4506: an unrecoverable release is failed back so Sonarr
    /// retries another NZB; a recoverable one is recorded degraded. Returns
    /// the number of releases re-checked.
    pub async fn drain_rechecks(&self) -> usize {
        let ids = self.inner.engine.take_recheck_requests();
        let mut done = 0;
        for nzo_id in ids {
            // Each re-check runs in its own task so a panic is contained;
            // the guard forgets the id on every outcome (finished, failed,
            // panicked or cancelled) so `seen` stays bounded.
            let guard = RecheckGuard {
                engine: self.inner.engine.clone(),
                nzo_id: nzo_id.clone(),
            };
            let service = self.clone();
            let id = nzo_id.clone();
            let task = tokio::spawn(async move { service.recheck_release(&id).await });
            if let Err(error) = task.await {
                log::error!("nzbvfs: suspect re-check nzo={nzo_id} failed: {error}");
            }
            drop(guard);
            done += 1;
        }
        done
    }

    async fn recheck_release(&self, nzo_id: &str) {
        if RECHECK_PANIC_ID
            .lock()
            .map(|id| id.as_deref() == Some(nzo_id))
            .unwrap_or(false)
        {
            panic!("injected re-check panic for {nzo_id}");
        }
        let Ok(rows) = self.inner.catalog.members_for_nzo(nzo_id) else {
            return;
        };
        let Some(layout) = rows
            .iter()
            .filter(|row| row.state == State::Ready)
            .find_map(|row| row.layout_json.as_deref())
            .and_then(|json| serde_json::from_str::<nzbvfs_engine::Layout>(json).ok())
        else {
            // Replaced, deleted or never published: nothing to re-check.
            return;
        };
        let concurrency = self.inner.intake_concurrency.get().copied().unwrap_or(4);
        let report = completeness::check_release_intake(
            self.inner.engine.source().as_ref(),
            &layout,
            concurrency,
            None,
        )
        .await;
        log::info!(
            "nzbvfs: suspect re-check nzo={nzo_id} articles={} missing={} verdict={:?}",
            report.counts.articles(),
            report.counts.data_missing,
            report.verdict
        );
        match &report.verdict {
            Verdict::Unrecoverable { message } => {
                match self.inner.catalog.fail_ready_nzo(nzo_id, message) {
                    Ok(_) => {
                        self.inner.counters.failures.fetch_add(1, Ordering::Relaxed);
                        self.bump_history();
                    }
                    Err(error) => {
                        log::warn!("nzbvfs: suspect re-check nzo={nzo_id} not failed: {error}");
                    }
                }
            }
            _ => self.record_intake_health(nzo_id, &report),
        }
    }

    /// Run [`SabService::drain_rechecks`] every `period` until the task is
    /// dropped. One pass at a time, so re-checks never pile up.
    pub fn spawn_recheck_drain(&self, period: Duration) -> tokio::task::JoinHandle<()> {
        let service = self.clone();
        let period = period.max(Duration::from_secs(1));
        tokio::spawn(async move {
            let mut tick = tokio::time::interval(period);
            tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            loop {
                tick.tick().await;
                service.drain_rechecks().await;
            }
        })
    }

    /// Re-drive every job still pending in the catalogue (GitHub #54): a job
    /// that was in flight when the process stopped has its NZB stored but no
    /// task. Call once after construction and before serving. At most
    /// `concurrency` jobs run at once, oldest first; the rest wait in the
    /// `nzbvfs_intake_queue_length` gauge. Returns how many jobs it found.
    pub fn resume_pending(&self, concurrency: usize) -> usize {
        // Paused intake claims nothing; a resume calls this again.
        if self.inner.paused.load(Ordering::Relaxed) {
            return 0;
        }
        let rows = match self.inner.catalog.members_with_nzo() {
            Ok(rows) => rows,
            Err(error) => {
                log::error!("nzbvfs: resume: cannot list pending jobs: {error}");
                return 0;
            }
        };
        let jobs: Vec<_> = rows
            .into_iter()
            .filter(|row| row.state == State::Pending)
            .filter_map(|row| {
                let nzo_id = row.sab_nzo_id.clone()?;
                let release_dir = parent_of(&row.path)?.to_string();
                let category = row
                    .category
                    .clone()
                    .unwrap_or_else(|| self.inner.config.default_category().name);
                // Skip a job whose task is already alive.
                let claim = RunningClaim::claim(&self.inner.running, &nzo_id)?;
                Some((nzo_id, row.nzb_blob, row.id, release_dir, category, claim))
            })
            .collect();
        let found = jobs.len();
        if found == 0 {
            return 0;
        }
        log::info!("nzbvfs: resume: re-driving {found} pending intake job(s)");
        self.inner
            .counters
            .intake_queue
            .fetch_add(found as u64, Ordering::Relaxed);
        let service = self.clone();
        let handle = tokio::runtime::Handle::current();
        let width = concurrency.max(1);
        tokio::task::spawn_blocking(move || {
            use futures_util::StreamExt;
            handle.block_on(
                futures_util::stream::iter(jobs)
                    .map(
                        |(nzo_id, nzb_bytes, row_id, release_dir, category, claim)| {
                            let service = service.clone();
                            async move {
                                let _claim = claim;
                                service
                                    .inner
                                    .counters
                                    .intake_queue
                                    .fetch_sub(1, Ordering::Relaxed);
                                // Paused while waiting for a slot: stay
                                // Pending and unclaimed until a resume.
                                if service.inner.paused.load(Ordering::Relaxed) {
                                    return;
                                }
                                service
                                    .run_open(nzo_id, nzb_bytes, row_id, release_dir, category)
                                    .await;
                            }
                        },
                    )
                    .buffer_unordered(width)
                    .for_each(|()| async {}),
            );
        });
        found
    }

    fn publish(
        &self,
        row_id: i64,
        nzo_id: &str,
        nzb_bytes: &[u8],
        release_dir: &str,
        category: &str,
        layout: &nzbvfs_engine::Layout,
    ) -> Result<(), String> {
        let catalog = &self.inner.catalog;
        let Some(row) = catalog
            .member_by_id(row_id)
            .map_err(|error| error.to_string())?
        else {
            return Ok(());
        };
        if row.state != State::Pending {
            return Ok(());
        }
        if layout.members.is_empty() {
            return Err("release has no members".into());
        }

        // Deduplicate names inside the release, and refuse a collision with
        // another release before any row is mutated.
        let mut paths = Vec::with_capacity(layout.members.len());
        let mut used = BTreeSet::new();
        for member in &layout.members {
            let base = sanitise_member(&member.name);
            let mut path = join_path(release_dir, &[&base]);
            let mut suffix = 1;
            while !used.insert(path.clone()) {
                path = join_path(release_dir, &[&format!("{base}.{suffix}")]);
                suffix += 1;
            }
            paths.push(path);
        }
        for path in &paths {
            if path != &row.path
                && catalog
                    .path_in_use(path)
                    .map_err(|error| error.to_string())?
            {
                return Err(format!("catalogue path already exists: {path}"));
            }
        }

        let now = unix_now();
        // One transaction for the whole release: either every member becomes
        // ready at the same instant or none of them moves. History therefore
        // can never show half a release, and a failure leaves the row pending
        // for `finish_failed`.
        catalog
            .publish_release(
                row.id,
                nzbvfs_catalog::ReleaseOrigin {
                    nzo_id,
                    nzb_blob: nzb_bytes,
                    category,
                    release_name: row.release_name.as_deref().unwrap_or_default(),
                    storage_dir: row.storage_dir.as_deref().unwrap_or_default(),
                },
                &paths,
                layout,
                now,
            )
            .map_err(|error| error.to_string())?;
        Ok(())
    }

    /// Record the intake check for the auditor. A full clean check records
    /// `healthy` (its first audit is done); a sampled clean check records a
    /// sample check only, so the member stays due for a full audit (WI-4512);
    /// a damaged but recoverable release records `degraded`. An inconclusive
    /// or unrecoverable check records nothing here.
    fn record_intake_health(&self, nzo_id: &str, report: &completeness::Report) {
        if !matches!(report.verdict, Verdict::Complete | Verdict::Degraded { .. }) {
            return;
        }
        let Some(health) = audit::apply_backfill(&audit::Health::unchecked(), report, unix_now())
        else {
            return;
        };
        let Ok(rows) = self.inner.catalog.members_for_nzo(nzo_id) else {
            return;
        };
        for row in rows.iter().filter(|row| row.state == State::Ready) {
            if let Err(error) = self.inner.catalog.save(row.id, &health) {
                log::warn!(
                    "nzbvfs: intake health title_id={} not saved: {error}",
                    row.id
                );
            }
        }
    }

    /// A Degraded intake starts a streamed repair at once, at the Background
    /// class (the engine runs at most two at a time), so the damaged articles
    /// are rebuilt before first play. The job is recorded in the catalogue so
    /// a restart can re-drive it, and the outcome lands there with a
    /// structured state and in the members' health `reason`.
    fn queue_intake_repair(
        &self,
        nzo_id: &str,
        release: &Arc<Release<S>>,
        report: &completeness::Report,
    ) {
        if !matches!(report.verdict, Verdict::Degraded { .. }) {
            return;
        }
        let Some((volume, segment)) = report.first_missing else {
            return;
        };
        self.start_repair(nzo_id, release, volume, segment);
    }

    /// Record and start the background repair of `release`, unless this
    /// release's repair task is already alive.
    fn start_repair(
        &self,
        nzo_id: &str,
        release: &Arc<Release<S>>,
        volume: usize,
        segment: usize,
    ) -> bool {
        let Some(claim) = RunningClaim::claim(&self.inner.repairing, nzo_id) else {
            return false;
        };
        let Some(handle) = release.queue_repair(volume, segment) else {
            // Say why nothing runs, so the member is not left Degraded with
            // no record.
            if let Err(error) =
                self.inner
                    .catalog
                    .queue_repair_job(nzo_id, volume, segment, unix_now())
            {
                log::warn!("nzbvfs: repair job {nzo_id} not recorded: {error}");
            }
            self.finish_repair(
                nzo_id,
                RepairJobState::Failed,
                Some("not_covered"),
                "no repair session for the volume".into(),
            );
            return false;
        };
        if let Err(error) = self
            .inner
            .catalog
            .queue_repair_job(nzo_id, volume, segment, unix_now())
        {
            log::warn!("nzbvfs: repair job {nzo_id} not recorded: {error}");
        }
        self.record_repair_note(nzo_id, "repair queued".into());
        let service = self.clone();
        let nzo_id = nzo_id.to_string();
        let release = Arc::clone(release);
        tokio::spawn(async move {
            let _claim = claim;
            service
                .drive_repair(&nzo_id, &release, volume, segment, handle, (0, 0))
                .await;
        });
        true
    }

    /// Wait for a queued repair and record how it ended. A repair that finds
    /// the release busy (a play-time repair holds it) is not a failure: wait
    /// for that repair, and record the outcome of the one that decides it.
    async fn drive_repair(
        &self,
        nzo_id: &str,
        release: &Arc<Release<S>>,
        volume: usize,
        segment: usize,
        handle: tokio::task::JoinHandle<Result<nzbvfs_engine::RepairOutcome, RepairFailure>>,
        spent: (u32, u32),
    ) {
        let mut result = handle.await;
        let (mut busy_rounds, mut budget_rounds) = spent;
        loop {
            match result {
                Ok(Ok(done)) => {
                    self.finish_repair(
                        nzo_id,
                        RepairJobState::Repaired,
                        None,
                        format!("repaired in background ({} blocks)", done.blocks),
                    );
                    return;
                }
                // Busy for good: another repair keeps the release. That is
                // not a failure of this job; leave it queued for the next
                // resume.
                Ok(Err(RepairFailure::Busy)) if busy_rounds >= REPAIR_BUSY_ROUNDS => {
                    self.finish_repair(
                        nzo_id,
                        RepairJobState::Queued,
                        Some("busy"),
                        "repair still queued: another repair kept the release busy".into(),
                    );
                    return;
                }
                // The hourly block budget is temporary: keep the job queued,
                // wait out the window, and try again.
                Ok(Err(RepairFailure::Budget)) => {
                    self.finish_repair(
                        nzo_id,
                        RepairJobState::Queued,
                        Some("budget"),
                        "repair deferred: the hourly repair budget is spent; will retry".into(),
                    );
                    if budget_rounds >= REPAIR_BUDGET_ROUNDS {
                        return;
                    }
                    budget_rounds += 1;
                    tokio::time::sleep(budget_window()).await;
                    result = match release.queue_repair(volume, segment) {
                        Some(handle) => handle.await,
                        None => {
                            self.finish_repair(
                                nzo_id,
                                RepairJobState::Failed,
                                Some("not_covered"),
                                "no repair session for the volume".into(),
                            );
                            return;
                        }
                    };
                }
                Ok(Err(RepairFailure::Busy)) => {
                    busy_rounds += 1;
                    self.record_repair_note(
                        nzo_id,
                        "repair in progress (another repair is running)".into(),
                    );
                    let Some(session) = release.repair_session_for(volume) else {
                        self.finish_repair(
                            nzo_id,
                            RepairJobState::Failed,
                            Some("not_covered"),
                            "no repair session for the volume".into(),
                        );
                        return;
                    };
                    let waited = tokio::time::timeout(REPAIR_BUSY_WAIT, session.wait_idle()).await;
                    if waited.is_ok() && session.state() == RepairState::Repaired {
                        self.finish_repair(
                            nzo_id,
                            RepairJobState::Repaired,
                            None,
                            "repaired by a concurrent repair".into(),
                        );
                        return;
                    }
                    result = match release.queue_repair(volume, segment) {
                        Some(handle) => handle.await,
                        None => {
                            self.finish_repair(
                                nzo_id,
                                RepairJobState::Failed,
                                Some("not_covered"),
                                "no repair session for the volume".into(),
                            );
                            return;
                        }
                    };
                }
                Ok(Err(error)) => {
                    self.finish_repair(
                        nzo_id,
                        RepairJobState::Failed,
                        Some(error.kind()),
                        format!("background repair failed: {error}"),
                    );
                    return;
                }
                Err(error) => {
                    self.finish_repair(
                        nzo_id,
                        RepairJobState::Failed,
                        Some("aborted"),
                        format!("background repair aborted: {error}"),
                    );
                    return;
                }
            }
        }
    }

    /// Test hook: drive the repair of a stored release as if its first
    /// background attempt had ended with `first`. It opens the release as a
    /// restart would, so a `Busy` first answer exercises the wait-and-retry
    /// path.
    #[doc(hidden)]
    pub async fn drive_repair_after(
        &self,
        nzo_id: &str,
        volume: usize,
        segment: usize,
        first: RepairFailure,
    ) -> Result<(), String> {
        self.drive_repair_after_spent(nzo_id, volume, segment, first, (0, 0))
            .await
    }

    /// As `drive_repair_after`, with the busy and budget retry rounds already
    /// spent, to reach the "give up and stay queued" paths without waiting.
    #[doc(hidden)]
    pub async fn drive_repair_after_spent(
        &self,
        nzo_id: &str,
        volume: usize,
        segment: usize,
        first: RepairFailure,
        spent: (u32, u32),
    ) -> Result<(), String> {
        let rows = self
            .inner
            .catalog
            .members_for_nzo(nzo_id)
            .map_err(|error| error.to_string())?;
        let row = rows.first().ok_or("no such release")?;
        let release_dir = parent_of(&row.path).ok_or("member has no directory")?;
        let nzb = Nzb::parse_bytes(&row.nzb_blob).map_err(|error| error.to_string())?;
        let release = self
            .inner
            .engine
            .open_named(nzo_id, name_of(release_dir).unwrap_or("download"), &nzb)
            .await
            .map_err(|error| error.to_string())?;
        self.inner
            .catalog
            .queue_repair_job(nzo_id, volume, segment, unix_now())
            .map_err(|error| error.to_string())?;
        let handle = tokio::spawn(async move { Err(first) });
        self.drive_repair(nzo_id, &release, volume, segment, handle, spent)
            .await;
        Ok(())
    }

    fn finish_repair(
        &self,
        nzo_id: &str,
        state: RepairJobState,
        failure: Option<&str>,
        note: String,
    ) {
        if let Err(error) =
            self.inner
                .catalog
                .finish_repair_job(nzo_id, state, failure, Some(&note), unix_now())
        {
            log::warn!("nzbvfs: repair job {nzo_id} outcome not recorded: {error}");
        }
        self.record_repair_note(nzo_id, note);
    }

    /// Re-drive the background repairs a restart interrupted: every job the
    /// catalogue holds as queued, plus members left Degraded with a
    /// "repair queued" note by a build that did not record jobs. Bounded to
    /// `concurrency` opens at once, one repair per release, and a release
    /// whose repair task is alive is skipped. Returns how many it found.
    pub fn resume_repairs(&self, concurrency: usize) -> usize {
        let rows = match self.inner.catalog.members_with_nzo() {
            Ok(rows) => rows,
            Err(error) => {
                log::error!("nzbvfs: resume: cannot list members for repairs: {error}");
                return 0;
            }
        };
        let mut hints: BTreeMap<String, Option<(usize, usize)>> = BTreeMap::new();
        match self.inner.catalog.pending_repair_jobs() {
            Ok(jobs) => {
                for job in jobs {
                    hints.insert(job.nzo_id, Some((job.volume, job.segment)));
                }
            }
            Err(error) => log::error!("nzbvfs: resume: cannot list repair jobs: {error}"),
        }
        let mut jobs = Vec::new();
        let mut seen = HashSet::new();
        for row in rows.into_iter().filter(|row| row.state == State::Ready) {
            let Some(nzo_id) = row.sab_nzo_id.clone() else {
                continue;
            };
            if seen.contains(&nzo_id) {
                continue;
            }
            let legacy = || {
                matches!(
                    self.inner.catalog.member_health(row.id),
                    Ok(Some(health)) if health.state == HealthState::Degraded
                        && health.reason.as_deref() == Some("repair queued")
                )
            };
            let hint = match hints.get(&nzo_id) {
                Some(hint) => *hint,
                None => {
                    if !legacy() || matches!(self.inner.catalog.repair_job(&nzo_id), Ok(Some(_))) {
                        continue;
                    }
                    None
                }
            };
            let Some(release_dir) = parent_of(&row.path).map(str::to_string) else {
                continue;
            };
            let Some(claim) = RunningClaim::claim(&self.inner.repairing, &nzo_id) else {
                continue;
            };
            // What was read above may be from before a repair task that has
            // just ended and released the claim: look again now it is held.
            let due = match hint {
                Some(_) => matches!(
                    self.inner.catalog.repair_job(&nzo_id),
                    Ok(Some(job)) if job.state == RepairJobState::Queued
                ),
                None => legacy(),
            };
            if !due {
                continue;
            }
            seen.insert(nzo_id.clone());
            jobs.push((nzo_id, row.nzb_blob, release_dir, hint, claim));
        }
        let found = jobs.len();
        if found == 0 {
            return 0;
        }
        log::info!("nzbvfs: resume: re-driving {found} queued repair(s)");
        let service = self.clone();
        let width = concurrency.max(1);
        let handle = tokio::runtime::Handle::current();
        // As `resume_pending`: the open futures are not `Send`, so the batch
        // runs on a blocking thread.
        tokio::task::spawn_blocking(move || {
            use futures_util::StreamExt;
            handle.block_on(
                futures_util::stream::iter(jobs)
                    .map(|(nzo_id, nzb_bytes, release_dir, hint, claim)| {
                        let service = service.clone();
                        async move {
                            service
                                .redrive_repair(&nzo_id, &nzb_bytes, &release_dir, hint, claim)
                                .await;
                        }
                    })
                    .buffer_unordered(width)
                    .for_each(|()| async {}),
            );
        });
        found
    }

    async fn redrive_repair(
        &self,
        nzo_id: &str,
        nzb_bytes: &[u8],
        release_dir: &str,
        hint: Option<(usize, usize)>,
        claim: RunningClaim,
    ) {
        // `start_repair` claims the release itself; this task holds the claim
        // until it has opened and queued, then hands over.
        let nzb = match Nzb::parse_bytes(nzb_bytes) {
            Ok(nzb) => nzb,
            Err(error) => {
                self.finish_repair(
                    nzo_id,
                    RepairJobState::Failed,
                    Some("open"),
                    format!("background repair failed: NZB is unusable: {error}"),
                );
                return;
            }
        };
        let release_name = name_of(release_dir).unwrap_or("download");
        let release = match self
            .inner
            .engine
            .open_named(nzo_id, release_name, &nzb)
            .await
        {
            Ok(release) => release,
            // A transient answer says nothing: leave the job queued for the
            // next restart.
            Err(OpenError::Article(error)) if error.is_transient() => {
                log::warn!("nzbvfs: resume repair {nzo_id}: open transient: {error}");
                return;
            }
            Err(error) => {
                self.finish_repair(
                    nzo_id,
                    RepairJobState::Failed,
                    Some("open"),
                    format!("background repair failed: {error}"),
                );
                return;
            }
        };
        let target = match hint {
            Some(target) => Some(target),
            None => {
                let report = completeness::check_release_intake(
                    self.inner.engine.source().as_ref(),
                    release.layout(),
                    self.inner.intake_concurrency.get().copied().unwrap_or(4),
                    None,
                )
                .await;
                match report.verdict {
                    Verdict::Degraded { .. } => report.first_missing,
                    _ => None,
                }
            }
        };
        let Some((volume, segment)) = target else {
            self.finish_repair(
                nzo_id,
                RepairJobState::Failed,
                Some("no_damage_found"),
                "background repair found nothing to repair".into(),
            );
            return;
        };
        drop(claim);
        if !self.start_repair(nzo_id, &release, volume, segment) {
            log::info!("nzbvfs: resume repair {nzo_id}: already running or not repairable");
        }
    }

    fn record_repair_note(&self, nzo_id: &str, note: String) {
        let Ok(rows) = self.inner.catalog.members_for_nzo(nzo_id) else {
            return;
        };
        for row in rows.iter().filter(|row| row.state == State::Ready) {
            let Ok(Some(mut health)) = self.inner.catalog.member_health(row.id) else {
                continue;
            };
            health.reason = Some(note.clone());
            if let Err(error) = self.inner.catalog.save(row.id, &health) {
                log::warn!("nzbvfs: repair note title_id={} not saved: {error}", row.id);
            }
        }
    }

    fn finish_failed(&self, row_id: i64, message: &str) {
        // A queue delete may have removed the row while the open ran; that is
        // a cancellation, not a failure to report.
        if self.inner.catalog.mark_failed(row_id, message).is_ok() {
            self.inner.counters.failures.fetch_add(1, Ordering::Relaxed);
            self.bump_history();
        }
    }

    // ------------------------------------------------------------ health/metrics

    /// Whether the mount answers a stat within `MOUNT_PROBE_TIMEOUT`.
    ///
    /// The stat runs on the blocking pool, so a hung FUSE session parks a
    /// blocking thread, not a tokio worker. At most one probe is outstanding:
    /// while one is still stuck, callers wait on that probe and never start
    /// another. A timeout or a panicked probe reads as not mounted.
    async fn mount_is_live(&self) -> bool {
        let mut rx = {
            let mut slot = self
                .inner
                .mount_slot
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            match slot.as_ref() {
                Some(outstanding) => outstanding.clone(),
                None => {
                    let probe = self
                        .inner
                        .mount_probe
                        .get()
                        .cloned()
                        .unwrap_or_else(|| Arc::new(stat_is_dir));
                    let path = self.inner.config.mount_path.clone();
                    let (done, rx) = watch::channel(None);
                    *slot = Some(rx.clone());
                    let owner = Arc::clone(&self.inner.mount_slot);
                    drop(tokio::task::spawn_blocking(move || {
                        let live =
                            std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| probe(&path)))
                                .unwrap_or(false);
                        owner
                            .lock()
                            .unwrap_or_else(|poisoned| poisoned.into_inner())
                            .take();
                        done.send_replace(Some(live));
                    }));
                    rx
                }
            }
        };
        let timeout = self
            .inner
            .mount_probe_timeout
            .get()
            .copied()
            .unwrap_or(MOUNT_PROBE_TIMEOUT);
        match tokio::time::timeout(timeout, rx.wait_for(|result| result.is_some())).await {
            Ok(Ok(result)) => matches!(*result, Some(true)),
            _ => false,
        }
    }

    async fn health(&self) -> Response {
        let mounted = self.mount_is_live().await;
        let cache = self
            .inner
            .cache_probe
            .get()
            .map(|probe| probe())
            .unwrap_or_default();
        let body = json!({
            "status": if mounted { "ok" } else { "degraded" },
            "pool": {
                "state": self.inner.config.pool.state,
                "servers": self.inner.config.pool.servers,
            },
            "mount": {
                "path": self.inner.config.mount_path.display().to_string(),
                "mounted": mounted,
            },
            "cache": {
                "used_bytes": cache.used_bytes,
                "budget_bytes": cache.budget_bytes,
                "open_members": self.inner.engine.cached_members(),
                "max_open": self.inner.engine.max_open(),
            },
        });
        Response::json(if mounted { 200 } else { 503 }, &body)
    }

    /// `GET /api/health/members?state=&since=` (WI-4450, design §3.3): the
    /// playability auditor's publication for arr-sync. It needs the API key,
    /// sent as the `X-Api-Key` header (or `apikey`). `state` keeps one health
    /// state; `since` (unix seconds) keeps rows checked at or after it. Paths
    /// are absolute on the mount, the form Sonarr knows.
    fn health_members(&self, request: &Request) -> Response {
        let key = request
            .header("x-api-key")
            .or_else(|| request.param("apikey"));
        match key {
            Some(key) if !key.is_empty() && constant_eq(key, &self.inner.config.api_key) => {}
            _ => return Response::json(401, &json!({"error": MSG_APIKEY_INCORRECT})),
        }
        let state = match request.param("state") {
            None | Some("") => None,
            Some(state) if HEALTH_STATES.contains(&state) => Some(state),
            Some(_) => {
                return Response::json(
                    400,
                    &json!({"error": format!("state must be one of {}", HEALTH_STATES.join(", "))}),
                );
            }
        };
        let since = match request.param("since") {
            None | Some("") => None,
            Some(value) => match value.parse::<i64>() {
                Ok(seconds) => Some(seconds),
                Err(_) => {
                    return Response::json(400, &json!({"error": "since must be unix seconds"}));
                }
            },
        };
        let (rows, tripped) = match (
            self.inner.catalog.published_health(state, since),
            self.inner.catalog.audit_tripped(),
        ) {
            (Ok(rows), Ok(tripped)) => (rows, tripped),
            (Err(error), _) | (_, Err(error)) => {
                return Response::json(500, &json!({"error": error.to_string()}));
            }
        };
        let mount = self.inner.config.mount_path.display().to_string();
        let members: Vec<Value> = rows
            .iter()
            .map(|(path, release, health)| {
                json!({
                    "path": join_path(&mount, &[path.trim_start_matches('/')]),
                    "release": release,
                    "state": health.state.as_str(),
                    "confirmed": health.state == HealthState::Unplayable,
                    "checked_at": health.checked_at.map(iso8601),
                    "full_checked_at": health.full_checked_at.map(iso8601),
                    "clean_full_audits": health.clean_full_audits,
                    "first_clean_at": health.first_clean_at.map(iso8601),
                    "segments_missing": health.segments_missing,
                    "reason": health.reason,
                })
            })
            .collect();
        Response::json(200, &json!({"tripped": tripped, "members": members}))
    }

    /// The playability auditor's gauges and counters (WI-4450).
    fn audit_metrics(&self) -> String {
        let checks = audit::check_totals();
        let counts = self.inner.catalog.health_state_counts().unwrap_or_default();
        let tripped = self.inner.catalog.audit_tripped().unwrap_or(false);
        let (audited, total) = self.inner.catalog.audit_coverage().unwrap_or((0, 0));
        let queue = self
            .inner
            .catalog
            .audit_queue_len(audit::now_secs())
            .unwrap_or(0);
        let coverage = if total == 0 {
            1.0
        } else {
            audited as f64 / total as f64
        };
        let mut out = String::from(
            "# HELP nzbvfs_audit_members Audited members by health state.\n\
             # TYPE nzbvfs_audit_members gauge\n",
        );
        for (state, count) in counts {
            out.push_str(&format!(
                "nzbvfs_audit_members{{state=\"{state}\"}} {count}\n"
            ));
        }
        out.push_str(
            "# HELP nzbvfs_audit_checks_total STAT checks made by the auditor, by outcome.\n\
             # TYPE nzbvfs_audit_checks_total counter\n",
        );
        for (outcome, value) in [
            ("present", checks.present),
            ("missing", checks.missing),
            ("unknown", checks.unknown),
        ] {
            out.push_str(&format!(
                "nzbvfs_audit_checks_total{{outcome=\"{outcome}\"}} {value}\n"
            ));
        }
        out.push_str(&format!(
            "# HELP nzbvfs_audit_tripped 1 while the circuit breaker is latched.\n\
             # TYPE nzbvfs_audit_tripped gauge\n\
             nzbvfs_audit_tripped {}\n\
             # HELP nzbvfs_audit_members_audited Ready members with a recorded audit.\n\
             # TYPE nzbvfs_audit_members_audited gauge\n\
             nzbvfs_audit_members_audited {audited}\n\
             # HELP nzbvfs_audit_members_total Ready members in the library.\n\
             # TYPE nzbvfs_audit_members_total gauge\n\
             nzbvfs_audit_members_total {total}\n\
             # HELP nzbvfs_audit_coverage Audited share of ready members (audited/total).\n\
             # TYPE nzbvfs_audit_coverage gauge\n\
             nzbvfs_audit_coverage {coverage}\n\
             # HELP nzbvfs_audit_queue_length Ready members due for an audit now.\n\
             # TYPE nzbvfs_audit_queue_length gauge\n\
             nzbvfs_audit_queue_length {queue}\n",
            u8::from(tripped),
        ));
        let progress = audit::backfill_progress();
        out.push_str(&format!(
            "# HELP nzbvfs_audit_articles_checked_total Articles STAT-checked by completeness checks.\n\
             # TYPE nzbvfs_audit_articles_checked_total counter\n\
             nzbvfs_audit_articles_checked_total {}\n\
             # HELP nzbvfs_audit_backfill_releases Backfill releases done and known so far.\n\
             # TYPE nzbvfs_audit_backfill_releases gauge\n\
             nzbvfs_audit_backfill_releases{{state=\"done\"}} {}\n\
             nzbvfs_audit_backfill_releases{{state=\"total\"}} {}\n",
            audit::articles_checked(),
            progress.done,
            progress.total,
        ));
        out
    }

    fn metrics(&self) -> Response {
        let counters = &self.inner.counters;
        let repair = self
            .inner
            .engine
            .repair_counters()
            .map(|counters| counters.snapshot())
            .unwrap_or_default();
        let body = format!(
            "# HELP nzbvfs_sab_requests_total HTTP requests handled by the SAB API.\n\
             # TYPE nzbvfs_sab_requests_total counter\n\
             nzbvfs_sab_requests_total {}\n\
             # HELP nzbvfs_sab_opens_total Background release opens started.\n\
             # TYPE nzbvfs_sab_opens_total counter\n\
             nzbvfs_sab_opens_total {}\n\
             # HELP nzbvfs_intake_jobs_active Intake jobs opening or STAT-checking now.\n\
             # TYPE nzbvfs_intake_jobs_active gauge\n\
             nzbvfs_intake_jobs_active {}\n\
             # HELP nzbvfs_intake_queue_length Intake jobs waiting for a slot to start.\n\
             # TYPE nzbvfs_intake_queue_length gauge\n\
             nzbvfs_intake_queue_length {}\n\
             # HELP nzbvfs_sab_failures_total Release opens that failed.\n\
             # TYPE nzbvfs_sab_failures_total counter\n\
             nzbvfs_sab_failures_total {}\n\
             # HELP nzbvfs_sab_bytes_served_total Response bytes written to clients.\n\
             # TYPE nzbvfs_sab_bytes_served_total counter\n\
             nzbvfs_sab_bytes_served_total {}\n\
             # HELP nzbvfs_repair_attempts_total PAR2 repairs started.\n\
             # TYPE nzbvfs_repair_attempts_total counter\n\
             nzbvfs_repair_attempts_total {}\n\
             # HELP nzbvfs_repair_succeeded_total PAR2 repairs that produced the article.\n\
             # TYPE nzbvfs_repair_succeeded_total counter\n\
             nzbvfs_repair_succeeded_total {}\n\
             # HELP nzbvfs_repair_failed_total PAR2 repairs that did not.\n\
             # TYPE nzbvfs_repair_failed_total counter\n\
             nzbvfs_repair_failed_total {}\n\
             # HELP nzbvfs_repair_blocks_total Blocks reconstructed.\n\
             # TYPE nzbvfs_repair_blocks_total counter\n\
             nzbvfs_repair_blocks_total {}\n\
             # HELP nzbvfs_repair_bytes_total Bytes reconstructed.\n\
             # TYPE nzbvfs_repair_bytes_total counter\n\
             nzbvfs_repair_bytes_total {}\n\
             # HELP nzbvfs_repair_budget_denied_total Repairs refused by the hourly budget.\n\
             # TYPE nzbvfs_repair_budget_denied_total counter\n\
             nzbvfs_repair_budget_denied_total {}\n\
             # HELP nzbvfs_repair_deadline_exceeded_total Reads that gave up waiting for a repair.\n\
             # TYPE nzbvfs_repair_deadline_exceeded_total counter\n\
             nzbvfs_repair_deadline_exceeded_total {}\n\
             # HELP nzbvfs_repair_too_large_total Repairs refused for exceeding the memory cap.\n\
             # TYPE nzbvfs_repair_too_large_total counter\n\
             nzbvfs_repair_too_large_total {}\n",
            counters.requests.load(Ordering::Relaxed),
            counters.opens.load(Ordering::Relaxed),
            counters.intake_active.load(Ordering::Relaxed),
            counters.intake_queue.load(Ordering::Relaxed),
            counters.failures.load(Ordering::Relaxed),
            counters.bytes_served.load(Ordering::Relaxed),
            repair.attempts,
            repair.succeeded,
            repair.failed,
            repair.blocks,
            repair.bytes,
            repair.budget_denied,
            repair.deadline_exceeded,
            repair.too_large,
        );
        let body = body
            + &format!(
                "# HELP nzbvfs_catalogue_wal_bytes Size of the catalogue's -wal file.\n\
                 # TYPE nzbvfs_catalogue_wal_bytes gauge\n\
                 nzbvfs_catalogue_wal_bytes {}\n",
                self.inner.catalog.wal_bytes()
            );
        let body = body + &self.audit_metrics();
        let body = body + &prefetch_metrics(self.inner.engine.prefetch_stats());
        let body = body + &nzbvfs_article::telemetry::render();
        let body = body + &nzbvfs_engine::memory_metrics();
        let body = body
            + &nzbvfs_article::viewer::render(
                env!("CARGO_PKG_VERSION"),
                option_env!("NZBVFS_GIT_SHA")
                    .filter(|sha| !sha.is_empty())
                    .unwrap_or("unknown"),
            );
        Response::new(200, "text/plain; version=0.0.4", body)
    }

    // ---------------------------------------------------------------- helpers

    fn groups(&self) -> BTreeMap<String, Vec<Member>> {
        let mut groups: BTreeMap<String, Vec<Member>> = BTreeMap::new();
        for member in self.inner.catalog.members_with_nzo().unwrap_or_default() {
            if let Some(nzo_id) = &member.sab_nzo_id {
                groups.entry(nzo_id.clone()).or_default().push(member);
            }
        }
        for rows in groups.values_mut() {
            rows.sort_by_key(|row| (row.member_index, row.id));
        }
        groups
    }

    /// The release name and its storage directory. Both come from the stored
    /// path, so they follow a rename Sonarr makes after the download completes.
    fn release_of(&self, row: &Member) -> (String, String) {
        let (name, dir) = self.release_dir_of(row);
        // The stored name is the one SAB chose at intake. A path can change
        // under it (a season pack keeps files in a subfolder; an import
        // renames), so the path is only the fallback for rows without it.
        let name = row
            .release_name
            .as_deref()
            .filter(|name| !name.is_empty())
            .map(str::to_string)
            .unwrap_or(name);
        // The directory fixed at intake wins over any path derivation, so a
        // member that has since moved cannot change what history reports.
        match row.storage_dir.as_deref().filter(|dir| !dir.is_empty()) {
            Some(stored) => (name, stored.to_string()),
            None => (name, dir),
        }
    }

    /// Whether the member still sits under the job's storage directory,
    /// whether the row carries the mount prefix or not.
    fn in_place(&self, row: &Member, storage: &str) -> bool {
        let mut prefixes = vec![format!("{}/", storage.trim_end_matches('/'))];
        let complete = self.inner.config.complete_dir.trim_end_matches('/');
        if let Some(rest) = storage.strip_prefix(complete) {
            let catalog = self.inner.config.catalog_complete_dir();
            prefixes.push(format!(
                "{}{}/",
                catalog.trim_end_matches('/'),
                rest.trim_end_matches('/')
            ));
        }
        prefixes.iter().any(|prefix| row.path.starts_with(prefix))
    }

    /// The path-derived release name and its storage directory.
    fn release_dir_of(&self, row: &Member) -> (String, String) {
        let category = self.inner.config.category(row.category.as_deref());
        let catalog_base = join_path(&self.inner.config.catalog_complete_dir(), &[&category.dir]);
        let absolute_base = join_path(&self.inner.config.complete_dir, &[&category.dir]);
        // Rows written now are mount-relative; rows written before that fix
        // carry the absolute mount prefix. Name the release from either, but
        // always hand SAB the absolute path the *arr can open.
        for base in [&catalog_base, &absolute_base] {
            let prefix = if base == "/" {
                "/".to_string()
            } else {
                format!("{base}/")
            };
            if let Some(rest) = row.path.strip_prefix(&prefix)
                && let Some((release, _)) = rest.split_once('/')
                && !release.is_empty()
            {
                return (release.to_string(), join_path(&absolute_base, &[release]));
            }
        }
        let release = parent_path(&row.path)
            .and_then(|storage| name_of(&storage).map(str::to_string))
            .unwrap_or_else(|| "download".to_string());
        (release.clone(), join_path(&absolute_base, &[&release]))
    }

    fn bump_history(&self) {
        self.inner.history_update.fetch_add(1, Ordering::Relaxed);
    }
}

impl<S: ByteSource + 'static> Handler for SabService<S> {
    fn handle<'a>(
        &'a self,
        request: Request,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Response> + Send + 'a>> {
        Box::pin(async move { self.dispatch(&request).await })
    }
}

// ------------------------------------------------------ library import (I4)

/// A disk title the import planner held back, with the reason in words.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BlockedTitle {
    pub title: String,
    pub reason: String,
}

/// What the Sync API cannot read from the catalogue: the last plan's blocked
/// titles and the daily search caps from the sync settings.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct ImportView {
    pub blocked: Vec<BlockedTitle>,
    pub cap_sonarr: u32,
    pub cap_radarr: u32,
}

/// The library import as the Sync API drives it. The binary implements it:
/// only the binary holds the sync settings and the arr clients, and this crate
/// does not depend on `nzbvfs-sync`.
pub trait SyncImport: Send + Sync {
    /// Run one import. `dry_run` plans only; otherwise it adds on nzb and
    /// records the mirror set. Returns the report as JSON. This blocks on arr
    /// calls, so the caller runs it off the async runtime. Errors are fixed
    /// wording and never carry a key or a value.
    fn start(&self, dry_run: bool) -> Result<Value, String>;
    /// The blocked titles and caps as last known.
    fn view(&self) -> ImportView;
}

/// Holds the single import run; released on drop, including on a panic.
struct ImportClaim<'a>(&'a AtomicBool);

impl Drop for ImportClaim<'_> {
    fn drop(&mut self) {
        self.0.store(false, Ordering::Release);
    }
}

impl<S: ByteSource + 'static> SabService<S> {
    /// Turn on the library import behind the Sync API (default: none, so the
    /// import routes answer 503 while the sync routes are on).
    pub fn with_sync_import(self, import: Arc<dyn SyncImport>) -> Self {
        let _ = self.inner.sync_import.set(import);
        self
    }

    /// `POST /api/ui/sync/import?dry_run=…`. Dry-run unless `dry_run` is
    /// `false`, `0`, `no` or `off`, so a bare POST only plans. One run at a
    /// time: a second one answers 409.
    pub(super) async fn sync_import_start(&self, request: &Request) -> Response {
        let Some(import) = self.inner.sync_import.get().cloned() else {
            return import_unavailable();
        };
        let dry_run = !matches!(
            request
                .param("dry_run")
                .map(str::to_ascii_lowercase)
                .as_deref(),
            Some("0" | "false" | "no" | "off")
        );
        let running = &self.inner.import_running;
        if running
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
            .is_err()
        {
            return Response::json(409, &json!({"error": "an import is already running"}));
        }
        let _claim = ImportClaim(running);
        match tokio::task::spawn_blocking(move || import.start(dry_run)).await {
            Ok(Ok(report)) => Response::json(200, &report),
            Ok(Err(message)) => Response::json(500, &json!({"error": message})),
            Err(_) => Response::json(500, &json!({"error": "import task failed"})),
        }
    }

    /// `GET /api/ui/sync/import`: per arr, the mirror titles still waiting for
    /// their search, the searches counted today against the cap, and the
    /// blocked titles with their reasons. Read-only.
    pub(super) fn sync_import_progress(&self) -> Response {
        let now = unix_now();
        let view = self
            .inner
            .sync_import
            .get()
            .map(|import| import.view())
            .unwrap_or_default();
        let mut arrs = serde_json::Map::new();
        for (arr, cap) in [
            (MirrorArr::Sonarr, view.cap_sonarr),
            (MirrorArr::Radarr, view.cap_radarr),
        ] {
            // Only the count is needed, so the full pending list is read.
            let pending = self.inner.catalog.pending_mirror_items(arr, u32::MAX);
            let used = self.inner.catalog.mirror_searches_today(arr, now);
            let (Ok(pending), Ok(used)) = (pending, used) else {
                return Response::json(500, &json!({"error": "mirror state unreadable"}));
            };
            arrs.insert(
                arr.as_str().into(),
                json!({
                    "pending": pending.len(),
                    "searched_today": used,
                    "cap": cap,
                    "room": cap.saturating_sub(used),
                }),
            );
        }
        let blocked: Vec<Value> = view
            .blocked
            .iter()
            .map(|b| json!({"title": b.title, "reason": b.reason}))
            .collect();
        Response::json(200, &json!({"arrs": arrs, "blocked": blocked}))
    }

    /// `DELETE /api/ui/sync/import/mirror/{arr}/{external_id}`: drop a title
    /// from the mirror set. Its ownership goes back to the one-owner rule on
    /// the next cycle. 404 when the title is not in the set.
    pub(super) fn sync_import_remove(&self, arr: &str, external_id: &str) -> Response {
        let arr = match arr {
            "sonarr" => MirrorArr::Sonarr,
            "radarr" => MirrorArr::Radarr,
            _ => {
                return Response::json(400, &json!({"error": "arr must be sonarr or radarr"}));
            }
        };
        let Ok(external_id) = external_id.parse::<u32>() else {
            return Response::json(400, &json!({"error": "external id must be a number"}));
        };
        match self.inner.catalog.remove_mirror_item(arr, external_id) {
            Ok(true) => Response::json(200, &json!({"removed": true})),
            Ok(false) => Response::json(404, &json!({"error": "not in the mirror set"})),
            Err(_) => Response::json(500, &json!({"error": "mirror state unwritable"})),
        }
    }
}

fn import_unavailable() -> Response {
    Response::json(503, &json!({"error": "library import is not available"}))
}

/// The queue slot status. A paused job stays paused; a title whose repair
/// could not proceed is `degraded`, never a healthy download still running.
fn slot_status(paused: bool, repair: Option<RepairState>) -> &'static str {
    if paused {
        "Paused"
    } else if matches!(repair, Some(RepairState::Failed | RepairState::Degraded)) {
        "degraded"
    } else {
        "Downloading"
    }
}

fn respond(xml_output: bool, root: &str, data: &Value) -> Response {
    if xml_output {
        let root = if root.is_empty() { "result" } else { root };
        Response::new(200, "text/xml", xml::render(root, data))
    } else if root.is_empty() {
        Response::json(200, data)
    } else {
        let mut map = serde_json::Map::new();
        map.insert(root.to_string(), data.clone());
        Response::json(200, &Value::Object(map))
    }
}

fn sab_error(xml_output: bool, message: &str) -> Response {
    respond(xml_output, "", &json!({"status": false, "error": message}))
}

fn wants_xml(request: &Request) -> bool {
    match request.param("output") {
        Some("xml") => true,
        Some(_) => false,
        // SAB 5 defaults to JSON. The legacy default is XML, and a caller that
        // says it wants JSON gets JSON.
        None => !request
            .header("accept")
            .is_some_and(|value| value.contains("application/json")),
    }
}

pub(super) fn constant_eq(left: &str, right: &str) -> bool {
    let left = left.as_bytes();
    let right = right.as_bytes();
    if left.len() != right.len() {
        return false;
    }
    let mut difference = 0u8;
    for (a, b) in left.iter().zip(right) {
        difference |= a ^ b;
    }
    difference == 0
}

fn fetch_url(url: &str) -> Result<Vec<u8>, String> {
    let mut response = ureq::get(url).call().map_err(|error| error.to_string())?;
    response
        .body_mut()
        .with_config()
        .limit(http::MAX_BODY as u64)
        .read_to_vec()
        .map_err(|error| error.to_string())
}

fn nzb_total(row: &Member) -> u64 {
    Nzb::parse_bytes(&row.nzb_blob)
        .map(|nzb| nzb.total_bytes())
        .unwrap_or(row.size)
}

fn next_nzo_id() -> String {
    static SEQUENCE: AtomicU64 = AtomicU64::new(0);
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|duration| duration.as_nanos())
        .unwrap_or(0);
    let sequence = SEQUENCE.fetch_add(1, Ordering::Relaxed);
    format!("SABnzbd_nzo_{nanos:032x}{sequence:04x}")
}

fn unix_now() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|duration| duration.as_secs() as i64)
        .unwrap_or(0)
}

fn unsigned_param(request: &Request, name: &str) -> usize {
    request
        .param(name)
        .and_then(|value| value.parse::<usize>().ok())
        .unwrap_or(0)
}

fn bool_param(request: &Request, name: &str) -> bool {
    matches!(
        request.param(name).map(str::to_ascii_lowercase).as_deref(),
        Some("1" | "true" | "yes" | "on")
    )
}

fn priority_name() -> &'static str {
    // Sonarr only needs a value from its priority enum, and it sends -100
    // ("Default") on addfile; `Normal` is the faithful queue rendering of it.
    "Normal"
}

fn megabytes(bytes: u64) -> String {
    format!("{:.2}", bytes as f64 / MEBI)
}

fn size_label(bytes: u64) -> String {
    if bytes >= 1024 * 1024 * 1024 {
        format!("{:.1} GB", bytes as f64 / (1024.0 * 1024.0 * 1024.0))
    } else if bytes >= 1024 * 1024 {
        format!("{:.1} MB", bytes as f64 / MEBI)
    } else if bytes >= 1024 {
        format!("{:.1} KB", bytes as f64 / 1024.0)
    } else {
        format!("{bytes} B")
    }
}

/// Join a stored absolute path with relative components, dropping empty and
/// leading components and never emitting a duplicate slash.
/// `unix` seconds as an RFC 3339 UTC timestamp, the form arr-sync parses.
fn iso8601(unix: i64) -> String {
    let days = unix.div_euclid(86_400);
    let seconds = unix.rem_euclid(86_400);
    let (year, month, day) = civil_from_days(days);
    format!(
        "{year:04}-{month:02}-{day:02}T{:02}:{:02}:{:02}Z",
        seconds / 3_600,
        seconds % 3_600 / 60,
        seconds % 60
    )
}

/// Days since 1970-01-01 as a proleptic Gregorian (year, month, day).
fn civil_from_days(days: i64) -> (i64, i64, i64) {
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let day_of_era = z.rem_euclid(146_097);
    let year_of_era =
        (day_of_era - day_of_era / 1_460 + day_of_era / 36_524 - day_of_era / 146_096) / 365;
    let day_of_year = day_of_era - (365 * year_of_era + year_of_era / 4 - year_of_era / 100);
    let shifted = (5 * day_of_year + 2) / 153;
    let day = day_of_year - (153 * shifted + 2) / 5 + 1;
    let month = if shifted < 10 {
        shifted + 3
    } else {
        shifted - 9
    };
    let year = year_of_era + era * 400 + i64::from(month <= 2);
    (year, month, day)
}

fn join_path(base: &str, parts: &[&str]) -> String {
    let mut out = String::from(base.trim_end_matches('/'));
    if out.is_empty() {
        out.push('/');
    }
    for part in parts {
        for component in part.split('/') {
            if component.is_empty() || component == "." {
                continue;
            }
            let component = if component == ".." { "__" } else { component };
            if out.ends_with('/') {
                out.push_str(component);
            } else {
                out.push('/');
                out.push_str(component);
            }
        }
    }
    out
}

fn parent_path(path: &str) -> Option<String> {
    let path = path.trim_end_matches('/');
    let index = path.rfind('/')?;
    if index == 0 {
        Some("/".into())
    } else {
        Some(path[..index].to_string())
    }
}

/// The directory part of a catalogue path.
fn parent_of(path: &str) -> Option<&str> {
    path.rsplit_once('/')
        .map(|(parent, _)| parent)
        .filter(|parent| !parent.is_empty())
}

fn name_of(path: &str) -> Option<&str> {
    let path = path.trim_end_matches('/');
    path.rsplit('/').next().filter(|name| !name.is_empty())
}

fn sanitise_release(name: &str) -> String {
    let name = strip_nzb(name);
    let cleaned: String = name
        .chars()
        .map(|character| match character {
            '/' | '\\' | '\0' => '_',
            other => other,
        })
        .collect();
    let cleaned = cleaned.trim().trim_matches('.').to_string();
    if cleaned.is_empty() {
        "release".into()
    } else {
        cleaned
    }
}

fn strip_nzb(name: &str) -> String {
    let name = name.trim();
    let lower = name.to_ascii_lowercase();
    if lower.ends_with(".nzb") {
        name[..name.len() - 4].to_string()
    } else {
        name.to_string()
    }
}

fn sanitise_member(name: &str) -> String {
    let mut parts = Vec::new();
    for component in name.split('/') {
        if component.is_empty() || component == "." {
            continue;
        }
        let component = if component == ".." { "__" } else { component };
        parts.push(component.replace(['\\', '\0'], "_"));
    }
    if parts.is_empty() {
        "member".into()
    } else {
        parts.join("/")
    }
}

fn derive_release_name(nzb: &Nzb) -> String {
    nzb.files
        .first()
        .map(|file| {
            let subject = file.subject.split(" yEnc").next().unwrap_or(&file.subject);
            sanitise_release(subject.trim())
        })
        .filter(|name| !name.is_empty())
        .unwrap_or_else(|| "release".into())
}

/// The readahead budget as Prometheus gauges (WI-4442). `queued` over
/// `streams` is the backlog each waiting stream holds; with the round-robin
/// budget no stream waits behind another's whole window. All zero when
/// prefetch is off.
fn prefetch_metrics(stats: Option<nzbvfs_engine::PrefetchStats>) -> String {
    let stats = stats.unwrap_or_default();
    let mut out = String::new();
    for (name, kind, help, value) in [
        (
            "nzbvfs_prefetch_capacity",
            "gauge",
            "Background readahead fetches allowed in flight engine-wide.",
            stats.capacity,
        ),
        (
            "nzbvfs_prefetch_queued",
            "gauge",
            "Planned readahead fetches waiting, across all streams.",
            stats.queued,
        ),
        (
            "nzbvfs_prefetch_in_flight",
            "gauge",
            "Background readahead fetches running now.",
            stats.in_flight,
        ),
        (
            "nzbvfs_prefetch_streams_waiting",
            "gauge",
            "Streams with readahead queued, served round-robin.",
            stats.streams,
        ),
        (
            "nzbvfs_prefetch_dropped_total",
            "counter",
            "Planned readahead fetches dropped because their stream seeked away.",
            stats.dropped,
        ),
        (
            "nzbvfs_prefetch_cancelled_total",
            "counter",
            "Readahead fetches already running when their stream seeked away, aborted (WI-4457).",
            stats.cancelled,
        ),
        (
            "nzbvfs_prefetch_wasted_bytes_total",
            "counter",
            "Encoded bytes fetched ahead and never read (WI-4490).",
            stats.wasted_bytes,
        ),
        (
            "nzbvfs_article_latency_microseconds",
            "gauge",
            "Smoothed article fetch latency measured on readahead.",
            stats.latency_us,
        ),
    ] {
        out.push_str(&format!(
            "# HELP {name} {help}\n# TYPE {name} {kind}\n{name} {value}\n"
        ));
    }
    out.push_str(
        "# HELP nzbvfs_prefetch_wasted_by_cause_bytes_total Encoded bytes fetched ahead and never read, by cause (WI-4497).\n\
         # TYPE nzbvfs_prefetch_wasted_by_cause_bytes_total counter\n",
    );
    for (cause, bytes) in [
        ("seek", stats.wasted_seek_bytes),
        ("close", stats.wasted_close_bytes),
        ("burst", stats.wasted_burst_bytes),
    ] {
        out.push_str(&format!(
            "nzbvfs_prefetch_wasted_by_cause_bytes_total{{cause=\"{cause}\"}} {bytes}\n"
        ));
    }
    out.push_str(
        "# HELP nzbvfs_open_to_first_byte_seconds Time from a volume's first read to its first bytes.\n\
         # TYPE nzbvfs_open_to_first_byte_seconds histogram\n",
    );
    for (i, bound) in nzbvfs_engine::TTFB_BUCKETS_S.iter().enumerate() {
        out.push_str(&format!(
            "nzbvfs_open_to_first_byte_seconds_bucket{{le=\"{bound}\"}} {}\n",
            stats.ttfb_buckets[i]
        ));
    }
    let total = stats.ttfb_buckets[nzbvfs_engine::TTFB_BUCKETS_S.len()];
    out.push_str(&format!(
        "nzbvfs_open_to_first_byte_seconds_bucket{{le=\"+Inf\"}} {total}\nnzbvfs_open_to_first_byte_seconds_sum {}\nnzbvfs_open_to_first_byte_seconds_count {total}\n",
        stats.ttfb_sum_us as f64 / 1e6
    ));
    out.push_str(
        "# HELP nzbvfs_stream_in_flight Articles in flight for one stream (busiest first).\n\
         # TYPE nzbvfs_stream_in_flight gauge\n\
         # HELP nzbvfs_stream_delivered_bytes_per_second Bytes per second the reader takes from the stream.\n\
         # TYPE nzbvfs_stream_delivered_bytes_per_second gauge\n\
         # HELP nzbvfs_stream_cap In-flight cap of one stream, its fair share weighted by read rate.\n\
         # TYPE nzbvfs_stream_cap gauge\n\
         # HELP nzbvfs_stream_share Fraction of the delivered bytes per second this stream gets.\n\
         # TYPE nzbvfs_stream_share gauge\n",
    );
    for (rank, s) in stats.stream_detail.iter().enumerate() {
        out.push_str(&format!(
            "nzbvfs_stream_in_flight{{rank=\"{rank}\"}} {}\nnzbvfs_stream_delivered_bytes_per_second{{rank=\"{rank}\"}} {}\nnzbvfs_stream_cap{{rank=\"{rank}\"}} {}\nnzbvfs_stream_share{{rank=\"{rank}\"}} {:.4}\n",
            s.in_flight, s.delivered_bps, s.cap, s.share
        ));
    }
    out.push_str(
        "# HELP nzbvfs_scaling_bytes_total Bytes fetched while the in-flight count was in the bucket.\n\
         # TYPE nzbvfs_scaling_bytes_total counter\n\
         # HELP nzbvfs_scaling_seconds_total Seconds spent with the in-flight count in the bucket; bytes over seconds is the rate, and where it stops rising is the knee.\n\
         # TYPE nzbvfs_scaling_seconds_total counter\n",
    );
    for (i, (bytes, us)) in stats.scaling.iter().enumerate() {
        let lo = i as u64 * nzbvfs_engine::SCALING_BUCKET;
        out.push_str(&format!(
            "nzbvfs_scaling_bytes_total{{inflight_from=\"{lo}\"}} {bytes}\nnzbvfs_scaling_seconds_total{{inflight_from=\"{lo}\"}} {}\n",
            *us as f64 / 1e6
        ));
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn paths_join_without_double_slashes() {
        assert_eq!(
            join_path("/complete", &["tv", "Release", "a.mkv"]),
            "/complete/tv/Release/a.mkv"
        );
        assert_eq!(
            join_path("/complete/", &["", "Release"]),
            "/complete/Release"
        );
        assert_eq!(join_path("/", &["a"]), "/a");
    }

    #[test]
    fn member_names_cannot_escape_the_release_directory() {
        assert_eq!(sanitise_member("../etc/passwd"), "__/etc/passwd");
        assert_eq!(sanitise_member("Subs/a.srt"), "Subs/a.srt");
        assert_eq!(sanitise_member(""), "member");
    }

    #[test]
    fn release_names_lose_the_nzb_suffix_and_separators() {
        assert_eq!(sanitise_release("Some.Release.nzb"), "Some.Release");
        assert_eq!(sanitise_release("a/b"), "a_b");
    }

    #[test]
    fn timestamps_are_rfc3339_utc() {
        assert_eq!(iso8601(0), "1970-01-01T00:00:00Z");
        assert_eq!(iso8601(1_700_000_000), "2023-11-14T22:13:20Z");
        assert_eq!(iso8601(951_782_400), "2000-02-29T00:00:00Z");
    }

    #[test]
    fn api_keys_compare_without_short_circuiting_on_content() {
        assert!(constant_eq("abc", "abc"));
        assert!(!constant_eq("abc", "abd"));
        assert!(!constant_eq("abc", "ab"));
    }

    #[test]
    fn a_failed_repair_slot_is_degraded_not_downloading() {
        assert_eq!(slot_status(false, Some(RepairState::Failed)), "degraded");
        assert_eq!(slot_status(false, Some(RepairState::Degraded)), "degraded");
        assert_eq!(
            slot_status(false, Some(RepairState::Repaired)),
            "Downloading"
        );
        assert_eq!(slot_status(false, None), "Downloading");
        assert_eq!(slot_status(true, Some(RepairState::Failed)), "Paused");
    }
}
