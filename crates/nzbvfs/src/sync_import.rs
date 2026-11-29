//! The library import behind the Sync API (WI-4955, B2). `nzbvfs-sab` owns the
//! routes but cannot see the sync settings or the arr clients, and
//! `nzbvfs-sync` cannot see the sab crate, so the binary, which holds both,
//! implements [`SyncImport`] here.

use std::sync::Mutex;

use nzbvfs_catalog::Catalog;
use nzbvfs_sab::{BlockedTitle, ImportView, SyncImport};
use nzbvfs_sync::{
    ImportError, ImportMode, ImportReport, Recorded, SyncConfig, request_import_movies,
    request_import_series,
};
use serde_json::{Value, json};

pub struct LibraryImport {
    config: SyncConfig,
    catalog: Catalog,
    /// The blocked titles of the last run, for the Sync page.
    blocked: Mutex<Vec<BlockedTitle>>,
}

impl LibraryImport {
    pub fn new(config: SyncConfig, catalog: Catalog) -> Self {
        Self {
            config,
            catalog,
            blocked: Mutex::new(Vec::new()),
        }
    }
}

impl SyncImport for LibraryImport {
    fn start(&self, dry_run: bool) -> Result<Value, String> {
        let mode = if dry_run {
            ImportMode::DryRun
        } else {
            ImportMode::Apply
        };
        let series =
            request_import_series(&self.config, &self.catalog, mode).map_err(|e| e.to_string())?;
        let movies = match request_import_movies(&self.config, &self.catalog, mode) {
            Ok(report) => Some(report),
            // No Radarr pair or no movie root folder: the movie import is off.
            Err(ImportError::NoRadarr | ImportError::NoMovieRootFolder) => None,
            Err(e) => return Err(e.to_string()),
        };
        let mut blocked = blocked_titles(&series);
        if let Some(report) = &movies {
            blocked.extend(blocked_titles(report));
        }
        if let Ok(mut held) = self.blocked.lock() {
            *held = blocked;
        }
        Ok(json!({
            "dry_run": dry_run,
            "series": report_json(&series),
            "movies": movies.as_ref().map(report_json),
        }))
    }

    fn view(&self) -> ImportView {
        let (cap_sonarr, cap_radarr) = match &self.config {
            SyncConfig::On(settings) => (
                settings.import_search_cap_sonarr,
                settings.import_search_cap_radarr,
            ),
            SyncConfig::Off => (0, 0),
        };
        ImportView {
            blocked: self
                .blocked
                .lock()
                .map(|held| held.clone())
                .unwrap_or_default(),
            cap_sonarr,
            cap_radarr,
        }
    }
}

fn blocked_titles(report: &ImportReport) -> Vec<BlockedTitle> {
    report
        .plan
        .blocked
        .iter()
        .map(|b| BlockedTitle {
            title: b.title.clone(),
            reason: b.reason.to_string(),
        })
        .collect()
}

fn report_json(report: &ImportReport) -> Value {
    json!({
        "to_add": report.plan.to_add.iter().map(|t| t.title.as_str()).collect::<Vec<_>>(),
        "already_present": report.plan.already_present.len(),
        "blocked": report.plan.blocked.iter()
            .map(|b| json!({"title": b.title, "reason": b.reason.to_string()}))
            .collect::<Vec<_>>(),
        "added": report.added.iter().map(recorded_json).collect::<Vec<_>>(),
        "mirrored_existing": report.mirrored_existing.iter().map(recorded_json).collect::<Vec<_>>(),
    })
}

fn recorded_json(r: &Recorded) -> Value {
    json!({
        "title": r.title,
        "external_id": r.external_id,
        "nzb_arr_id": r.nzb_arr_id,
    })
}
