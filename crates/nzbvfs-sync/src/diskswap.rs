//! Swap an unplayable episode from Usenet to disk, and fail back (WI-4540, S5).
//!
//! Port of arr-sync's `swap.py` (see `tools/arr-sync/README.md`):
//!
//! 1. re-grab: the grab is marked failed so sonarr-nzb blocklists it and
//!    searches again;
//! 2. wait up to 48 hours for a healthy replacement (outcome `healed`);
//! 3. disk: add the series to sonarr-disk unmonitored if absent, monitor the
//!    episode there, unmonitor it on sonarr-nzb, search on disk;
//! 4. finish: when the disk file is imported, delete the nzb file and lock the
//!    episode for 30 days (outcome `swapped`).
//!
//! Fail back skips the wait: an episode sonarr-nzb cannot complete (grabs
//! failed `fallback_failures` times, no release within
//! `fallback_no_release_hours` of the last failure, or the auditor marked it
//! unrecoverable) takes the disk steps directly.
//!
//! Rules this module keeps:
//!
//! - Nothing is written to the disk arr unless the ladder is at "allow disk
//!   writes" and the swap-to-disk setting is on ([`SwapSettings::allow_disk_writes`]).
//!   With it off, no request of any kind reaches sonarr-disk, reads included.
//!   The disk client's own gate (`SonarrV3`, S1) is a second lock on the same door.
//! - The swap's progress is recorded in the catalogue: the attempt before a
//!   step runs, the step once it has run. A restart resumes at the recorded
//!   step, and each step checks the arr first so a repeat writes nothing twice.
//! - The master flag is read before every step; off stops the swap where it is.
//! - Health fails closed; `tripped` means nothing acts.

use std::fmt;

use nzbvfs_arr::{ArrError, SonarrApi, Written};
use nzbvfs_catalog::{Catalog, CatalogError, SwapState};
use serde_json::{Map, Value, json};

use crate::health::{HealthError, HealthSource, Member, STATE_HEALTHY, Snapshot};
use crate::metrics::Metrics;
use crate::plan::series_key;
use crate::time::parse_iso;

pub const DIR_TO_DISK: &str = "to_disk";
pub const DIR_FAIL_BACK: &str = "fail_back";
pub const REASON_FAILED_GRABS: &str = "failed_grabs";
pub const REASON_NO_RELEASE: &str = "no_release";
pub const REASON_AUDITOR: &str = "auditor_unrecoverable";
pub const REGRAB_WINDOW_SECS: i64 = 48 * 3600;
pub const LOCK_SECS: i64 = 30 * 86_400;
pub const SEARCH_RETRY_SECS: i64 = 24 * 3600;

const TO_DISK_STEPS: &[&str] = &[
    "regrab",
    "regrab_wait",
    "disk_series",
    "disk_monitor",
    "nzb_unmonitor",
    "disk_search",
    "disk_wait",
];
const FAIL_BACK_STEPS: &[&str] = &[
    "disk_series",
    "disk_monitor",
    "nzb_unmonitor",
    "disk_search",
];
/// Steps that touch sonarr-disk. With disk writes off they are logged, never run.
const DISK_STEPS: &[&str] = &["disk_series", "disk_monitor", "disk_search", "disk_wait"];

#[derive(Debug, Clone)]
pub struct SwapSettings {
    /// `apply` on and `dry-run` off. Off: read, log, write nothing.
    pub apply: bool,
    /// The ladder's "allow disk writes" step.
    pub allow_disk_writes: bool,
    pub max_swaps_per_day: u32,
    pub disk_root_folder: Option<String>,
    pub disk_quality_profile_id: Option<i64>,
    pub fallback_failures: u32,
    pub fallback_no_release_hours: u32,
}

impl Default for SwapSettings {
    fn default() -> Self {
        Self {
            apply: false,
            allow_disk_writes: false,
            max_swaps_per_day: 20,
            disk_root_folder: None,
            disk_quality_profile_id: None,
            fallback_failures: 2,
            fallback_no_release_hours: 24,
        }
    }
}

#[derive(Debug)]
pub enum SwapError {
    Arr(ArrError),
    Health(HealthError),
    Catalog(CatalogError),
    Other(String),
}

impl fmt::Display for SwapError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            SwapError::Arr(e) => write!(f, "{e}"),
            SwapError::Health(e) => write!(f, "{e}"),
            SwapError::Catalog(e) => write!(f, "swap state: {e}"),
            SwapError::Other(m) => write!(f, "{m}"),
        }
    }
}
impl std::error::Error for SwapError {}
impl From<ArrError> for SwapError {
    fn from(e: ArrError) -> Self {
        SwapError::Arr(e)
    }
}
impl From<HealthError> for SwapError {
    fn from(e: HealthError) -> Self {
        SwapError::Health(e)
    }
}
impl From<CatalogError> for SwapError {
    fn from(e: CatalogError) -> Self {
        SwapError::Catalog(e)
    }
}

/// What one cycle did.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct SwapResult {
    pub started: u32,
    pub swapped: u32,
    pub healed: u32,
    pub failed_back: u32,
    pub tripped: bool,
    /// The master flag was off: nothing was read or written.
    pub disabled: bool,
}

type Row = nzbvfs_catalog::SwapRecord;

/// What a step reports.
enum Next {
    /// The step is done; record it and go on.
    Done,
    /// Nothing more to do this cycle; the swap waits at its recorded step.
    Wait,
    /// The swap is over.
    Finish(&'static str, SwapState),
}

struct Located {
    series: Value,
    file: Value,
    episode: Value,
}

pub struct SwapCycle {
    pub disk: Box<dyn SonarrApi + Send + Sync>,
    pub nzb: Box<dyn SonarrApi + Send + Sync>,
    pub health: Box<dyn HealthSource>,
    pub catalog: Catalog,
    pub metrics: std::sync::Arc<Metrics>,
    pub settings: SwapSettings,
    /// The live master flag, read before every step.
    pub enabled: Box<dyn Fn() -> bool + Send + Sync>,
    pub now: Box<dyn Fn() -> i64 + Send + Sync>,
}

impl SwapCycle {
    pub fn run_cycle(&self) -> Result<SwapResult, SwapError> {
        let mut result = SwapResult::default();
        if !(self.enabled)() {
            result.disabled = true;
            return Ok(result);
        }
        // Fails closed: no clear answer is an error and nothing acts.
        let snapshot = self.health.snapshot()?;
        if snapshot.tripped {
            log::warn!("nzbvfs audit breaker is tripped; no swap acts this cycle");
            result.tripped = true;
            return Ok(result);
        }
        let nzb_series = self.nzb.list_series()?;

        for row in self.catalog.active_swaps()? {
            if row.direction != DIR_TO_DISK && row.direction != DIR_FAIL_BACK {
                continue;
            }
            if !self.settings.apply {
                log::info!(
                    "dry-run would resume swap {} step={}",
                    fields(&row.series_key, row.season, row.episode, None),
                    row.step
                );
                continue;
            }
            self.run_row(
                &row.series_key,
                row.season,
                row.episode,
                &snapshot,
                &mut result,
            )?;
        }
        for member in snapshot.confirmed_unplayable() {
            if self.consider(member, &nzb_series, &snapshot, &mut result)? {
                result.started += 1;
            }
        }
        self.fallback_cycle(&snapshot, &nzb_series, &mut result)?;
        Ok(result)
    }

    // ---- start ----------------------------------------------------------

    fn consider(
        &self,
        member: &Member,
        nzb_series: &[Value],
        snapshot: &Snapshot,
        result: &mut SwapResult,
    ) -> Result<bool, SwapError> {
        let Some(found) = self.locate(&member.path, nzb_series)? else {
            log::info!(
                "unplayable title has no nzb episode, skipped path={}",
                member.path
            );
            return Ok(false);
        };
        let key = series_key(&found.series);
        let release = member.release.clone().or_else(|| release_of(&member.path));
        let (season, number) = season_episode(&found.episode)?;
        if let Some(existing) = self.catalog.swap(&key, season, number)?
            && existing.state == SwapState::Active
        {
            return Ok(false);
        }
        let now = (self.now)();
        if self.catalog.episode_locked(&key, season, number, now)? {
            log::info!(
                "swap locked after a recent swap {}",
                fields(&key, season, number, release.as_deref())
            );
            return Ok(false);
        }
        if !self.settings.apply {
            log::info!(
                "dry-run would start swap {}",
                fields(&key, season, number, release.as_deref())
            );
            return Ok(false);
        }
        let episode_id = id_of(&found.episode);
        let history = self.nzb.list_episode_history(episode_id)?;
        let grab = newest(&grab_records(&history));
        let mut ctx = Map::new();
        ctx.insert("nzb_series_id".into(), json!(id_of(&found.series)));
        ctx.insert("nzb_episode_id".into(), json!(episode_id));
        ctx.insert("original_file_id".into(), json!(id_of(&found.file)));
        ctx.insert(
            "history_id".into(),
            grab.map(id_of).map_or(Value::Null, |i| json!(i)),
        );
        ctx.insert("release".into(), json!(release));
        if !self.catalog.restart_swap(
            &key,
            season,
            number,
            DIR_TO_DISK,
            &Value::Object(ctx).to_string(),
            now,
        )? {
            return Ok(false);
        }
        self.metrics
            .increment("swaps_total", &[("outcome", "started")]);
        log::info!(
            "swap started {}",
            fields(&key, season, number, release.as_deref())
        );
        self.run_row(&key, season, number, snapshot, result)?;
        Ok(true)
    }

    // ---- fail back to the legacy sonarr-disk -----------------------------

    fn fallback_cycle(
        &self,
        snapshot: &Snapshot,
        nzb_series: &[Value],
        result: &mut SwapResult,
    ) -> Result<(), SwapError> {
        let mut seen = std::collections::BTreeSet::new();
        for member in snapshot.unrecoverable_members() {
            let Some(found) = self.locate(&member.path, nzb_series)? else {
                log::info!(
                    "unrecoverable title has no nzb episode, skipped path={}",
                    member.path
                );
                continue;
            };
            let release = member.release.clone().or_else(|| release_of(&member.path));
            self.fail_back(
                &found.series,
                &found.episode,
                REASON_AUDITOR,
                id_of(&found.file),
                release,
                &mut seen,
                snapshot,
                result,
            )?;
        }
        if self.settings.fallback_failures == 0 && self.settings.fallback_no_release_hours == 0 {
            return Ok(());
        }
        for series in nzb_series {
            if series.get("monitored") == Some(&Value::Bool(false)) {
                continue;
            }
            for episode in self.nzb.list_episodes(id_of(series))? {
                if episode.get("monitored") != Some(&Value::Bool(true))
                    || episode.get("hasFile") == Some(&Value::Bool(true))
                {
                    continue;
                }
                let history = self.nzb.list_episode_history(id_of(&episode))?;
                if let Some(reason) = self.fallback_reason(&history) {
                    let release = release_name(&history);
                    self.fail_back(
                        series, &episode, reason, 0, release, &mut seen, snapshot, result,
                    )?;
                }
            }
        }
        Ok(())
    }

    fn fallback_reason(&self, history: &[Value]) -> Option<&'static str> {
        let failures: Vec<&Value> = history
            .iter()
            .filter(|h| event(h) == "downloadfailed" || event(h) == "4")
            .collect();
        if failures.is_empty() {
            return None;
        }
        let threshold = self.settings.fallback_failures as usize;
        if threshold > 0 && failures.len() >= threshold {
            return Some(REASON_FAILED_GRABS);
        }
        let hours = i64::from(self.settings.fallback_no_release_hours);
        if hours == 0 {
            return None;
        }
        let last = failures.iter().filter_map(|h| date(h)).max()?;
        let grabbed_again = grab_records(history)
            .iter()
            .any(|h| date(h).is_some_and(|d| d > last));
        let waited = (self.now)() - last;
        (!grabbed_again && waited >= hours * 3600).then_some(REASON_NO_RELEASE)
    }

    #[allow(clippy::too_many_arguments)]
    fn fail_back(
        &self,
        series: &Value,
        episode: &Value,
        reason: &'static str,
        file_id: i64,
        release: Option<String>,
        seen: &mut std::collections::BTreeSet<(String, u32, u32)>,
        snapshot: &Snapshot,
        result: &mut SwapResult,
    ) -> Result<(), SwapError> {
        let key = series_key(series);
        let (season, number) = season_episode(episode)?;
        if !seen.insert((key.clone(), season, number)) {
            return Ok(());
        }
        let text = fields(&key, season, number, release.as_deref());
        if let Some(existing) = self.catalog.swap(&key, season, number)?
            && (existing.state == SwapState::Active
                || (existing.direction == DIR_FAIL_BACK && existing.state == SwapState::Done))
        {
            return Ok(());
        }
        let now = (self.now)();
        if self.catalog.episode_locked(&key, season, number, now)? {
            return Ok(());
        }
        if !self.settings.apply || !self.settings.allow_disk_writes {
            log::info!(
                "would fail back to sonarr-disk reason={reason} {text} ({})",
                if self.settings.apply {
                    "disk writes off"
                } else {
                    "dry-run"
                }
            );
            return Ok(());
        }
        if self.catalog.swap_starts_today(DIR_FAIL_BACK, now)? >= self.settings.max_swaps_per_day {
            log::warn!("daily cap reached; fail back deferred {text}");
            return Ok(());
        }
        let ctx = json!({
            "nzb_series_id": id_of(series),
            "nzb_episode_id": id_of(episode),
            "original_file_id": file_id,
            "release": release,
            "reason": reason,
            "counted": true,
        });
        if !self
            .catalog
            .restart_swap(&key, season, number, DIR_FAIL_BACK, &ctx.to_string(), now)?
        {
            return Ok(());
        }
        self.catalog.count_swap_start(DIR_FAIL_BACK, now)?;
        log::info!("fail back started reason={reason} {text}");
        self.run_row(&key, season, number, snapshot, result)
    }

    // ---- advance ----------------------------------------------------------

    fn run_row(
        &self,
        key: &str,
        season: u32,
        episode: u32,
        snapshot: &Snapshot,
        result: &mut SwapResult,
    ) -> Result<(), SwapError> {
        loop {
            // Turning the flag off stops the swap at its recorded step.
            if !(self.enabled)() {
                log::info!(
                    "sync is off; swap waits {}",
                    fields(key, season, episode, None)
                );
                return Ok(());
            }
            let Some(row) = self.catalog.swap(key, season, episode)? else {
                return Ok(());
            };
            if row.state != SwapState::Active {
                return Ok(());
            }
            let steps = if row.direction == DIR_FAIL_BACK {
                FAIL_BACK_STEPS
            } else {
                TO_DISK_STEPS
            };
            let next = if row.step.is_empty() {
                0
            } else {
                match steps.iter().position(|s| *s == row.step) {
                    Some(i) => i + 1,
                    None => {
                        let error = format!("unknown swap step {:?}", row.step);
                        self.catalog.record_swap_error(
                            key,
                            season,
                            episode,
                            &error,
                            (self.now)(),
                        )?;
                        return Err(SwapError::Other(error));
                    }
                }
            };
            let Some(step) = steps.get(next).copied() else {
                self.catalog
                    .finish_swap(key, season, episode, SwapState::Done, (self.now)())?;
                return Ok(());
            };
            if DISK_STEPS.contains(&step) && !self.settings.allow_disk_writes {
                self.log_disk_plan(&row);
                return Ok(());
            }
            let mut ctx = self.load_ctx(&row)?;
            // Recorded before the step runs.
            ctx.insert("attempt".into(), json!(step));
            self.save_ctx(&row, &ctx)?;
            match self.step(step, &row, &mut ctx, snapshot) {
                Err(error) => {
                    let _ = self.save_ctx(&row, &ctx);
                    self.catalog.record_swap_error(
                        key,
                        season,
                        episode,
                        &error.to_string(),
                        (self.now)(),
                    )?;
                    return Err(error);
                }
                Ok(Next::Wait) => {
                    self.save_ctx(&row, &ctx)?;
                    return Ok(());
                }
                Ok(Next::Done) => {
                    ctx.remove("attempt");
                    self.save_ctx(&row, &ctx)?;
                    self.catalog
                        .record_swap_step(key, season, episode, step, (self.now)())?;
                }
                Ok(Next::Finish(outcome, state)) => {
                    ctx.remove("attempt");
                    ctx.insert("outcome".into(), json!(outcome));
                    self.save_ctx(&row, &ctx)?;
                    self.catalog
                        .record_swap_step(key, season, episode, step, (self.now)())?;
                    self.catalog
                        .finish_swap(key, season, episode, state, (self.now)())?;
                    self.outcome(outcome, result);
                    return Ok(());
                }
            }
        }
    }

    fn outcome(&self, name: &str, result: &mut SwapResult) {
        match name {
            "swapped" => result.swapped += 1,
            "healed" => result.healed += 1,
            "failed_back" => result.failed_back += 1,
            _ => {}
        }
        self.metrics.increment("swaps_total", &[("outcome", name)]);
    }

    fn load_ctx(&self, row: &Row) -> Result<Map<String, Value>, SwapError> {
        let text = self
            .catalog
            .swap_ctx(&row.series_key, row.season, row.episode)?;
        match serde_json::from_str::<Value>(&text) {
            Ok(Value::Object(map)) => Ok(map),
            _ => Ok(Map::new()),
        }
    }

    fn save_ctx(&self, row: &Row, ctx: &Map<String, Value>) -> Result<(), SwapError> {
        self.catalog.set_swap_ctx(
            &row.series_key,
            row.season,
            row.episode,
            &Value::Object(ctx.clone()).to_string(),
            (self.now)(),
        )?;
        Ok(())
    }

    fn log_disk_plan(&self, row: &Row) {
        log::info!(
            "disk writes off; would move to disk: add series to sonarr-disk unmonitored if \
             absent, monitor the episode there, unmonitor it on sonarr-nzb, search; nzb entry stays {}",
            fields(&row.series_key, row.season, row.episode, None)
        );
    }

    fn step(
        &self,
        step: &str,
        row: &Row,
        ctx: &mut Map<String, Value>,
        snapshot: &Snapshot,
    ) -> Result<Next, SwapError> {
        match step {
            "regrab" => self.regrab(ctx),
            "regrab_wait" => self.regrab_wait(row, ctx, snapshot),
            "disk_series" => self.disk_series(row, ctx),
            "disk_monitor" => self.disk_monitor(row, ctx),
            "nzb_unmonitor" => self.nzb_unmonitor(ctx),
            "disk_search" => self.disk_search(row, ctx),
            "disk_wait" => self.disk_wait(row, ctx),
            other => Err(SwapError::Other(format!("unknown swap step {other:?}"))),
        }
    }

    /// Mark the grab failed so Sonarr blocklists it and searches again.
    fn regrab(&self, ctx: &mut Map<String, Value>) -> Result<Next, SwapError> {
        let episode_id = geti(ctx, "nzb_episode_id");
        let history = self.nzb.list_episode_history(episode_id)?;
        let grab = newest(&grab_records(&history));
        match grab {
            None => {
                self.nzb.search_episodes(&[episode_id])?;
            }
            Some(g) if !failed_since(&history, g) => {
                self.nzb.mark_grab_failed(id_of(g))?;
            }
            Some(_) => {}
        }
        let now = (self.now)();
        ctx.insert("regrab_at".into(), json!(now));
        ctx.insert("deadline".into(), json!(now + REGRAB_WINDOW_SECS));
        ctx.insert(
            "history_id".into(),
            grab.map(id_of).map_or(Value::Null, |i| json!(i)),
        );
        log::info!("regrab requested ctx={}", episode_id);
        Ok(Next::Done)
    }

    fn regrab_wait(
        &self,
        row: &Row,
        ctx: &mut Map<String, Value>,
        snapshot: &Snapshot,
    ) -> Result<Next, SwapError> {
        let series_id = geti(ctx, "nzb_series_id");
        let episode_id = geti(ctx, "nzb_episode_id");
        let text = fields(&row.series_key, row.season, row.episode, None);
        let nzb_episodes = self.nzb.list_episodes(series_id)?;
        let Some(episode) = find_by_id(&nzb_episodes, episode_id) else {
            log::warn!("nzb episode gone; swap cancelled {text}");
            self.metrics
                .increment("swaps_total", &[("outcome", "cancelled")]);
            return Ok(Next::Finish("episode_gone", SwapState::Cancelled));
        };
        let file_id = episode
            .get("episodeFileId")
            .and_then(Value::as_i64)
            .unwrap_or(0);
        if episode.get("hasFile") == Some(&Value::Bool(true))
            && file_id != 0
            && file_id != geti(ctx, "original_file_id")
        {
            let member = self
                .file_path(series_id, file_id)?
                .and_then(|path| snapshot.get(&path));
            if let Some(m) = member {
                let regrab_at = ctx.get("regrab_at").and_then(Value::as_i64);
                if m.state == STATE_HEALTHY
                    && matches!((m.checked_at, regrab_at), (Some(c), Some(r)) if c >= r)
                {
                    log::info!("swap healed by re-grab {text}");
                    return Ok(Next::Finish("healed", SwapState::Done));
                }
            }
        }
        let now = (self.now)();
        match ctx.get("deadline").and_then(Value::as_i64) {
            Some(deadline) if now >= deadline => {}
            _ => return Ok(Next::Wait),
        }
        if !self.settings.allow_disk_writes {
            // Checked before the daily cap is spent: no disk move starts.
            self.log_disk_plan(row);
            return Ok(Next::Wait);
        }
        if ctx.get("counted") != Some(&Value::Bool(true)) {
            if self.catalog.swap_starts_today(DIR_TO_DISK, now)? >= self.settings.max_swaps_per_day
            {
                log::warn!("daily swap cap reached; swap deferred {text}");
                return Ok(Next::Wait);
            }
            self.catalog.count_swap_start(DIR_TO_DISK, now)?;
            ctx.insert("counted".into(), json!(true));
        }
        log::info!("re-grab window expired; moving to disk {text}");
        Ok(Next::Done)
    }

    fn disk_series(&self, row: &Row, ctx: &mut Map<String, Value>) -> Result<Next, SwapError> {
        let found = self
            .disk
            .list_series()?
            .into_iter()
            .find(|s| series_key(s) == row.series_key);
        let series = match found {
            Some(s) => s,
            None => self.add_disk_series(&row.series_key)?,
        };
        ctx.insert("disk_series_id".into(), json!(id_of(&series)));
        Ok(Next::Done)
    }

    fn add_disk_series(&self, key: &str) -> Result<Value, SwapError> {
        log::info!("adding series to sonarr-disk key={key} unmonitored");
        let Some(tvdb) = key.strip_prefix("tvdb:") else {
            return Err(SwapError::Other(format!(
                "cannot add {key} to sonarr-disk: no TVDB id"
            )));
        };
        let matched = self.disk.lookup_series(key)?.into_iter().find(|s| {
            s.get("tvdbId")
                .map(|v| v.to_string().trim_matches('"').to_string())
                .as_deref()
                == Some(tvdb)
        });
        let Some(mut series) = matched else {
            return Err(SwapError::Other(format!(
                "sonarr-disk lookup found no series for {key}"
            )));
        };
        let root = match &self.settings.disk_root_folder {
            Some(r) => r.clone(),
            None => {
                let roots = self.disk.list_root_folders()?;
                roots
                    .first()
                    .and_then(|r| r.get("path"))
                    .and_then(Value::as_str)
                    .map(str::to_string)
                    .ok_or_else(|| SwapError::Other("sonarr-disk has no root folder".into()))?
            }
        };
        let profile = match self.settings.disk_quality_profile_id {
            Some(p) => p,
            None => {
                let profiles = self.disk.list_quality_profiles()?;
                profiles
                    .first()
                    .map(id_of)
                    .ok_or_else(|| SwapError::Other("sonarr-disk has no quality profile".into()))?
            }
        };
        if let Some(obj) = series.as_object_mut() {
            obj.insert("rootFolderPath".into(), json!(root));
            obj.insert("qualityProfileId".into(), json!(profile));
        }
        applied(self.disk.add_series(&series)?)
    }

    fn disk_monitor(&self, row: &Row, ctx: &mut Map<String, Value>) -> Result<Next, SwapError> {
        let episodes = self.disk.list_episodes(geti(ctx, "disk_series_id"))?;
        let Some(episode) = episodes
            .iter()
            .find(|e| season_episode(e).ok() == Some((row.season, row.episode)))
        else {
            return Err(SwapError::Other(format!(
                "sonarr-disk has no S{:02}E{:02}",
                row.season, row.episode
            )));
        };
        if episode.get("monitored") != Some(&Value::Bool(true)) {
            applied(self.disk.set_episode_monitored(episode, true)?)?;
        }
        ctx.insert("disk_episode_id".into(), json!(id_of(episode)));
        Ok(Next::Done)
    }

    fn nzb_unmonitor(&self, ctx: &mut Map<String, Value>) -> Result<Next, SwapError> {
        let episodes = self.nzb.list_episodes(geti(ctx, "nzb_series_id"))?;
        let Some(episode) = find_by_id(&episodes, geti(ctx, "nzb_episode_id")) else {
            return Err(SwapError::Other(
                "nzb episode vanished before it was unmonitored".into(),
            ));
        };
        if episode.get("monitored") == Some(&Value::Bool(true)) {
            applied(self.nzb.set_episode_monitored(episode, false)?)?;
        }
        Ok(Next::Done)
    }

    fn disk_search(&self, row: &Row, ctx: &mut Map<String, Value>) -> Result<Next, SwapError> {
        applied(self.disk.search_episodes(&[geti(ctx, "disk_episode_id")])?)?;
        let text = fields(&row.series_key, row.season, row.episode, None);
        log::info!("disk search started {text}");
        if row.direction == DIR_FAIL_BACK {
            let reason = ctx
                .get("reason")
                .and_then(Value::as_str)
                .unwrap_or("unknown")
                .to_string();
            self.metrics
                .increment("episodes_failed_back_total", &[("reason", &reason)]);
            log::info!("failed back to sonarr-disk reason={reason} {text}");
            return Ok(Next::Finish("failed_back", SwapState::Done));
        }
        ctx.insert("searched_at".into(), json!((self.now)()));
        Ok(Next::Done)
    }

    fn disk_wait(&self, row: &Row, ctx: &mut Map<String, Value>) -> Result<Next, SwapError> {
        let text = fields(&row.series_key, row.season, row.episode, None);
        let disk_episode_id = geti(ctx, "disk_episode_id");
        let episodes = self.disk.list_episodes(geti(ctx, "disk_series_id"))?;
        let Some(episode) = find_by_id(&episodes, disk_episode_id) else {
            return Err(SwapError::Other(
                "sonarr-disk episode vanished while the swap waited".into(),
            ));
        };
        let now = (self.now)();
        if episode.get("hasFile") != Some(&Value::Bool(true)) {
            if now - ctx.get("searched_at").and_then(Value::as_i64).unwrap_or(0)
                >= SEARCH_RETRY_SECS
            {
                applied(self.disk.search_episodes(&[disk_episode_id])?)?;
                ctx.insert("searched_at".into(), json!(now));
            }
            log::info!("unplayable, no replacement yet {text}; nzb entry stays");
            return Ok(Next::Wait);
        }
        let series_id = geti(ctx, "nzb_series_id");
        let nzb_episodes = self.nzb.list_episodes(series_id)?;
        let file_id = find_by_id(&nzb_episodes, geti(ctx, "nzb_episode_id"))
            .and_then(|e| e.get("episodeFileId").and_then(Value::as_i64))
            .unwrap_or(0);
        // A restart after the delete but before the record finds the file gone.
        let still_there = self
            .nzb
            .list_episode_files(series_id)?
            .iter()
            .any(|f| id_of(f) == file_id);
        if file_id != 0 && still_there {
            applied(self.nzb.delete_episode_file(file_id)?)?;
        }
        self.catalog
            .lock_episode(&row.series_key, row.season, row.episode, now + LOCK_SECS)?;
        log::info!("swap complete {text}");
        Ok(Next::Finish("swapped", SwapState::Done))
    }

    // ---- lookups ----------------------------------------------------------

    fn locate(&self, path: &str, nzb_series: &[Value]) -> Result<Option<Located>, SwapError> {
        for series in nzb_series {
            let root = series
                .get("path")
                .and_then(Value::as_str)
                .unwrap_or("")
                .trim_end_matches('/');
            if root.is_empty() || !path.starts_with(&format!("{root}/")) {
                continue;
            }
            let series_id = id_of(series);
            let Some(file) = self
                .nzb
                .list_episode_files(series_id)?
                .into_iter()
                .find(|f| f.get("path").and_then(Value::as_str) == Some(path))
            else {
                return Ok(None);
            };
            let Some(episode) = self.nzb.list_episodes(series_id)?.into_iter().find(|e| {
                e.get("episodeFileId").and_then(Value::as_i64).unwrap_or(0) == id_of(&file)
            }) else {
                return Ok(None);
            };
            return Ok(Some(Located {
                series: series.clone(),
                file,
                episode,
            }));
        }
        Ok(None)
    }

    fn file_path(&self, series_id: i64, file_id: i64) -> Result<Option<String>, SwapError> {
        Ok(self
            .nzb
            .list_episode_files(series_id)?
            .iter()
            .find(|f| id_of(f) == file_id)
            .map(|f| {
                f.get("path")
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .to_string()
            }))
    }
}

/// A disk write that the arr client's gate skipped is an error: this module
/// only runs a disk step when it believes the gate is open.
pub(crate) fn applied<T>(written: Written<T>) -> Result<T, SwapError> {
    written
        .applied()
        .ok_or_else(|| SwapError::Other("write skipped: the arr client's gate is closed".into()))
}

pub(crate) fn fields(key: &str, season: u32, episode: u32, release: Option<&str>) -> String {
    let mut out = format!("key={key} S{season:02}E{episode:02}");
    if let Some(r) = release {
        out.push_str(&format!(
            " release={}",
            r.split_whitespace().collect::<Vec<_>>().join(" ")
        ));
    }
    out
}

/// The release name from a library path: its folder below the series, else
/// the file stem.
pub(crate) fn release_of(path: &str) -> Option<String> {
    let stem = path
        .rsplit('/')
        .next()?
        .rsplit_once('.')
        .map_or(path, |(s, _)| s);
    Some(stem.to_string()).filter(|s| !s.is_empty())
}

pub(crate) fn id_of(v: &Value) -> i64 {
    v.get("id").and_then(Value::as_i64).unwrap_or(0)
}

pub(crate) fn geti(ctx: &Map<String, Value>, name: &str) -> i64 {
    ctx.get(name).and_then(Value::as_i64).unwrap_or(0)
}

pub(crate) fn season_episode(episode: &Value) -> Result<(u32, u32), SwapError> {
    let get = |k: &str| {
        episode
            .get(k)
            .and_then(Value::as_u64)
            .and_then(|n| u32::try_from(n).ok())
    };
    match (get("seasonNumber"), get("episodeNumber")) {
        (Some(s), Some(e)) => Ok((s, e)),
        _ => Err(SwapError::Other(
            "episode without a season and number".into(),
        )),
    }
}

pub(crate) fn find_by_id(episodes: &[Value], id: i64) -> Option<&Value> {
    episodes.iter().find(|e| id_of(e) == id)
}

fn event(record: &Value) -> String {
    record
        .get("eventType")
        .map(|v| v.as_str().map_or_else(|| v.to_string(), str::to_string))
        .unwrap_or_default()
        .to_lowercase()
}

fn date(record: &Value) -> Option<i64> {
    record
        .get("date")
        .and_then(Value::as_str)
        .and_then(parse_iso)
}

fn grab_records(history: &[Value]) -> Vec<&Value> {
    history
        .iter()
        .filter(|h| matches!(event(h).as_str(), "grabbed" | "1"))
        .collect()
}

/// Sonarr returns history newest-first; take the newest by date to be safe.
fn newest<'a>(records: &[&'a Value]) -> Option<&'a Value> {
    records
        .iter()
        .copied()
        .max_by_key(|h| date(h).unwrap_or(i64::MIN))
}

fn failed_since(history: &[Value], grab: &Value) -> bool {
    let since = date(grab);
    history.iter().any(|h| {
        matches!(event(h).as_str(), "downloadfailed" | "4")
            && match (since, date(h)) {
                (Some(s), Some(w)) => w >= s,
                _ => true,
            }
    })
}

fn release_name(history: &[Value]) -> Option<String> {
    newest(&grab_records(history))
        .and_then(|g| g.get("sourceTitle"))
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .map(str::to_string)
}
