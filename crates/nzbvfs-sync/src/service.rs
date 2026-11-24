//! Start the sync task, or not (WI-4539). With the flag off nothing happens:
//! the catalogue is not touched and no arr client is built.

use std::fmt;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::thread::JoinHandle;

use nzbvfs_arr::{Instance, Side, SonarrV3};
use nzbvfs_catalog::{Catalog, CatalogError};

use crate::config::{SyncConfig, SyncSettings};
use crate::metrics::Metrics;
use crate::syncer::{PairSyncer, spawn_dry_run};

#[derive(Debug)]
pub enum StartError {
    Catalog(CatalogError),
}

impl fmt::Display for StartError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            StartError::Catalog(e) => write!(f, "sync state: {e}"),
        }
    }
}
impl std::error::Error for StartError {}

pub struct SyncHandle {
    pub stop: Arc<AtomicBool>,
    pub thread: JoinHandle<()>,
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
    if settings.ladder.apply && !settings.writes_enabled() {
        log::warn!(
            "sync ladder level {} requested; this build is dry-run only and writes nothing",
            settings.ladder.level()
        );
    }
    let stop = Arc::new(AtomicBool::new(false));
    let thread = spawn_dry_run(
        pair_syncer(settings, metrics),
        settings.interval,
        stop.clone(),
    );
    Ok(Some(SyncHandle { stop, thread }))
}

fn pair_syncer(s: &SyncSettings, metrics: Arc<Metrics>) -> PairSyncer {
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
    }
}
