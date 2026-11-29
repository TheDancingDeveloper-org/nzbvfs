//! Start the sync task, or not (WI-4539). With the flag off nothing happens:
//! the catalogue is not touched and no arr client is built.

use std::fmt;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread::JoinHandle;
use std::time::Duration;

use nzbvfs_arr::{Instance, Side, SonarrV3};
use nzbvfs_catalog::{Catalog, CatalogError};

use crate::config::{SyncConfig, SyncSettings};
use crate::diskswap::{SwapCycle, SwapSettings};
use crate::health::CatalogHealth;
use crate::import::{ImportMode, MirrorKind, request_follow_new, request_mirror_search};
use crate::metrics::Metrics;
use crate::probe::{ProbeCycle, ProbeSettings};
use crate::syncer::{FollowNew, MirrorSearch, PairSyncer, ProbePreview, spawn_dry_run_with};
use crate::view::{EpisodeOwner, SharedSnapshot, SyncSnapshot};

#[derive(Debug)]
pub enum StartError {
    Catalog(CatalogError),
    /// Swap to disk is on but a setting it needs is missing.
    Config(String),
}

impl fmt::Display for StartError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            StartError::Catalog(e) => write!(f, "sync state: {e}"),
            StartError::Config(m) => write!(f, "sync configuration: {m}"),
        }
    }
}
impl std::error::Error for StartError {}

pub struct SyncHandle {
    pub stop: Arc<AtomicBool>,
    pub thread: JoinHandle<()>,
    /// The swap-to-disk task, only when the ladder allows it.
    pub swap_thread: Option<JoinHandle<()>>,
    /// The disk-to-Usenet task, only when the ladder allows it.
    pub probe_thread: Option<JoinHandle<()>>,
    /// What the last planner run saw. Read-only for the page; no API keys.
    pub snapshot: SharedSnapshot,
}

/// `Ok(None)` when the master flag is off. When on, creates the sync tables
/// and runs the dry-run task. The task is read-only whatever the ladder says.
pub fn start(
    config: &SyncConfig,
    catalog: &Catalog,
    metrics: Arc<Metrics>,
) -> Result<Option<SyncHandle>, StartError> {
    let SyncConfig::On(settings) = config else {
        return Ok(None);
    };
    catalog.enable_sync_schema().map_err(StartError::Catalog)?;
    if settings.ladder.apply
        && !settings.writes_enabled()
        && !settings.swap_to_disk_active()
        && !settings.swap_to_nzb_active()
    {
        log::warn!(
            "sync ladder level {} requested; this build is dry-run only and writes nothing",
            settings.ladder.level()
        );
    }
    let stop = Arc::new(AtomicBool::new(false));
    let swap_cycle = if settings.swap_to_disk_active() {
        Some(swap_cycle(
            settings,
            catalog,
            metrics.clone(),
            stop.clone(),
        )?)
    } else {
        None
    };
    let probe_cycle = if settings.swap_to_nzb_active() {
        Some(probe_cycle(
            settings,
            catalog,
            metrics.clone(),
            stop.clone(),
        )?)
    } else {
        None
    };
    // The step is known from the settings before the first run finishes.
    let snapshot = SharedSnapshot::new(std::sync::RwLock::new(Some(SyncSnapshot {
        step: step_name(settings.ladder.level()).into(),
        ..Default::default()
    })));
    let on_plan = plan_publisher(settings, snapshot.clone());
    let thread = spawn_dry_run_with(
        pair_syncer(settings, catalog, metrics),
        settings.interval,
        stop.clone(),
        on_plan,
    );
    let swap_thread = swap_cycle.map(|c| spawn_swap(c, settings.interval, stop.clone()));
    let probe_thread = probe_cycle.map(|c| spawn_probe(c, settings.interval, stop.clone()));
    Ok(Some(SyncHandle {
        stop,
        thread,
        swap_thread,
        probe_thread,
        snapshot,
    }))
}

fn step_name(level: u8) -> &'static str {
    match level {
        1 => "dry-run",
        2 => "apply",
        3 => "allow disk writes",
        _ => "swap enabled",
    }
}

/// Cycles between arr version reads.
const VERSION_REFRESH_CYCLES: u32 = 30;

/// Publish the arr versions, the ladder step and the owners after each run.
/// The versions are read (GET) from the instances; no key reaches the snapshot.
fn plan_publisher(
    s: &SyncSettings,
    snapshot: SharedSnapshot,
) -> Box<dyn FnMut(&crate::plan::Plan) + Send> {
    let disk = Instance::new("sonarr-disk", &s.disk.base_url, &s.disk.api_key, Side::Disk);
    let nzb = Instance::new("sonarr-nzb", &s.nzb.base_url, &s.nzb.api_key, Side::Nzb);
    let step = step_name(s.ladder.level());
    // Versions rarely change, and each read is a GET with a 10 s timeout:
    // refresh every VERSION_REFRESH_CYCLES cycles, or at once after an error.
    let mut cached: Vec<(String, String)> = Vec::new();
    let mut cycles_since = 0u32;
    Box::new(move |plan| {
        if cached.is_empty() || cycles_since >= VERSION_REFRESH_CYCLES {
            cached = [&disk, &nzb]
                .iter()
                .map(|i| {
                    let v = nzbvfs_arr::read_version_string(i).unwrap_or_else(|_| "unknown".into());
                    (i.name.clone(), v)
                })
                .collect();
            cycles_since = 0;
        } else {
            cycles_since += 1;
        }
        // A failed read is retried on the next cycle.
        if cached.iter().any(|(_, v)| v == "unknown") {
            cycles_since = VERSION_REFRESH_CYCLES;
        }
        let arrs = cached.clone();
        let owners = plan
            .episode_actions
            .iter()
            .map(|e| EpisodeOwner {
                series: e.title.clone(),
                season: e.season.max(0) as u32,
                episode: e.episode.max(0) as u32,
                owner: e.owner.to_string(),
                reason: if e.owner == "disk" {
                    "disk holds a file".into()
                } else {
                    "no file on disk".into()
                },
            })
            .collect();
        if let Ok(mut g) = snapshot.write() {
            *g = Some(SyncSnapshot {
                arrs,
                step: step.into(),
                owners,
            });
        }
    })
}

/// The swap task. Its disk client opens the write gate only because
/// [`SyncSettings::swap_to_disk_active`] is true: the ladder is at "allow disk
/// writes" and the swap-to-disk step is on.
fn swap_cycle(
    s: &SyncSettings,
    catalog: &Catalog,
    metrics: Arc<Metrics>,
    stop: Arc<AtomicBool>,
) -> Result<SwapCycle, StartError> {
    let mount = s.mount_path.clone().ok_or_else(|| {
        StartError::Config("NZBVFS_SYNC_MOUNT_PATH is required with swap to disk".into())
    })?;
    let disk = Instance::new("sonarr-disk", &s.disk.base_url, &s.disk.api_key, Side::Disk);
    let nzb = Instance::new("sonarr-nzb", &s.nzb.base_url, &s.nzb.api_key, Side::Nzb);
    Ok(SwapCycle {
        disk: Box::new(SonarrV3::new(disk).with_allow_writes(true)),
        nzb: Box::new(SonarrV3::new(nzb)),
        health: Box::new(CatalogHealth::new(catalog.clone(), mount)),
        catalog: catalog.clone(),
        metrics,
        settings: SwapSettings {
            apply: true,
            allow_disk_writes: true,
            max_swaps_per_day: s.max_swaps_per_day,
            disk_root_folder: s.disk_root_folder.clone(),
            disk_quality_profile_id: s.disk_quality_profile_id,
            fallback_failures: s.fallback_failures,
            fallback_no_release_hours: s.fallback_no_release_hours,
        },
        // Stopping the task is the flag going off: every step checks it.
        enabled: Box::new(move || !stop.load(Ordering::Relaxed)),
        now: Box::new(|| {
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map_or(0, |d| d.as_secs() as i64)
        }),
    })
}

/// The disk-to-Usenet task. Its disk client opens the write gate only because
/// [`SyncSettings::swap_to_nzb_active`] is true: the ladder is at "allow disk
/// writes" and the swap-to-Usenet step is on.
fn probe_cycle(
    s: &SyncSettings,
    catalog: &Catalog,
    metrics: Arc<Metrics>,
    stop: Arc<AtomicBool>,
) -> Result<ProbeCycle, StartError> {
    let mount = s.mount_path.clone().ok_or_else(|| {
        StartError::Config("NZBVFS_SYNC_MOUNT_PATH is required with swap to Usenet".into())
    })?;
    if s.nzb_root_folder.is_none() {
        return Err(StartError::Config(
            "NZBVFS_SYNC_NZB_ROOT_FOLDER is required with swap to Usenet".into(),
        ));
    }
    let disk = Instance::new("sonarr-disk", &s.disk.base_url, &s.disk.api_key, Side::Disk);
    let nzb = Instance::new("sonarr-nzb", &s.nzb.base_url, &s.nzb.api_key, Side::Nzb);
    Ok(ProbeCycle {
        disk: Box::new(SonarrV3::new(disk).with_allow_writes(true)),
        nzb: Box::new(SonarrV3::new(nzb)),
        health: Box::new(CatalogHealth::new(catalog.clone(), mount)),
        catalog: catalog.clone(),
        metrics,
        settings: ProbeSettings {
            apply: true,
            allow_disk_writes: true,
            swap_to_usenet: true,
            max_swaps_per_day: s.max_swaps_per_day,
            probes_per_day: s.probes_per_day,
            nzb_root_folder: s.nzb_root_folder.clone(),
            nzb_quality_profile_id: s.nzb_quality_profile_id,
            require_recycle_bin: s.require_recycle_bin,
        },
        enabled: Box::new(move || !stop.load(Ordering::Relaxed)),
        now: Box::new(|| {
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map_or(0, |d| d.as_secs() as i64)
        }),
    })
}

fn spawn_probe(cycle: ProbeCycle, interval: Duration, stop: Arc<AtomicBool>) -> JoinHandle<()> {
    std::thread::spawn(move || {
        while !stop.load(Ordering::Relaxed) {
            match cycle.run_cycle() {
                Ok(r) => log::info!(
                    "sync probe cycle started={} completed={} dropped={} refused={} tripped={}",
                    r.started,
                    r.completed,
                    r.dropped,
                    r.refused,
                    r.tripped
                ),
                Err(e) => log::warn!("sync probe cycle failed: {e}"),
            }
            let mut waited = Duration::ZERO;
            while waited < interval && !stop.load(Ordering::Relaxed) {
                let step = Duration::from_millis(250).min(interval - waited);
                std::thread::sleep(step);
                waited += step;
            }
        }
    })
}

fn spawn_swap(cycle: SwapCycle, interval: Duration, stop: Arc<AtomicBool>) -> JoinHandle<()> {
    std::thread::spawn(move || {
        while !stop.load(Ordering::Relaxed) {
            match cycle.run_cycle() {
                Ok(r) => log::info!(
                    "sync swap cycle started={} swapped={} healed={} failed_back={} tripped={}",
                    r.started,
                    r.swapped,
                    r.healed,
                    r.failed_back,
                    r.tripped
                ),
                Err(e) => log::warn!("sync swap cycle failed: {e}"),
            }
            let mut waited = Duration::ZERO;
            while waited < interval && !stop.load(Ordering::Relaxed) {
                let step = Duration::from_millis(250).min(interval - waited);
                std::thread::sleep(step);
                waited += step;
            }
        }
    })
}

fn pair_syncer(s: &SyncSettings, catalog: &Catalog, metrics: Arc<Metrics>) -> PairSyncer {
    let disk = Instance::new("sonarr-disk", &s.disk.base_url, &s.disk.api_key, Side::Disk);
    let nzb = Instance::new("sonarr-nzb", &s.nzb.base_url, &s.nzb.api_key, Side::Nzb);
    PairSyncer {
        // Writes stay closed on both: the dry-run task holds only `ReadApi`.
        disk: Box::new(SonarrV3::new(disk)),
        nzb: Box::new(SonarrV3::new(nzb)),
        metrics,
        tag_disk: s.tag_disk.clone(),
        tag_nzb: s.tag_nzb.clone(),
        probes: Default::default(),
        catalog: Some(catalog.clone()),
        // Sync on with dry-run on: the probe reads and logs, never writes. A
        // live probe task (all gates on) does the real work instead.
        probe_preview: (s.ladder.dry_run && !s.swap_to_nzb_active()).then(|| ProbePreview {
            probes_per_day: s.probes_per_day,
            nzb_root_folder: s.nzb_root_folder.clone(),
        }),
        follow_new: follow_new(s, catalog),
        mirror_search: mirror_search(s, catalog),
    }
}

/// The daily-cap mirror search (WI-4955, B1). With the sync flag on it runs
/// once per cycle for each arr: Sonarr always, Radarr only when its nzb client
/// is configured. The mode follows the ladder: apply searches, otherwise the
/// cycle plans and logs only. A failing arr does not stop the other; the first
/// error is returned and logged by the cycle.
fn mirror_search(s: &SyncSettings, catalog: &Catalog) -> Option<MirrorSearch> {
    let mode = if s.ladder.apply {
        ImportMode::Apply
    } else {
        ImportMode::DryRun
    };
    let mut kinds = vec![MirrorKind::Series];
    if s.radarr_nzb.is_some() {
        kinds.push(MirrorKind::Movie);
    }
    let config = SyncConfig::On(Box::new(s.clone()));
    let catalog = catalog.clone();
    Some(Box::new(move |now| {
        let mut first_error = None;
        for kind in &kinds {
            match request_mirror_search(&config, &catalog, *kind, mode, now) {
                Ok(report) => log::info!(
                    "mirror search kind={:?} room={} searched={} planned={}",
                    kind,
                    report.room,
                    report.searched.len(),
                    report.planned.len()
                ),
                Err(e) => {
                    first_error.get_or_insert(e);
                }
            }
        }
        first_error.map_or(Ok(()), Err)
    }))
}

/// The follow-new step (WI-4945). Only with the setting on and the ladder at
/// apply; otherwise `None`, so the cycle makes no import call. The import
/// writes to nzb only.
fn follow_new(s: &SyncSettings, catalog: &Catalog) -> Option<FollowNew> {
    if !(s.import_follow_new && s.ladder.apply) {
        return None;
    }
    let config = SyncConfig::On(Box::new(s.clone()));
    let catalog = catalog.clone();
    Some(Box::new(move || request_follow_new(&config, &catalog)))
}
