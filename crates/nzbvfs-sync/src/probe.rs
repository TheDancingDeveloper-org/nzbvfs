//! Move a disk episode to Usenet once it passes the probe gates (WI-4541, S6).
//!
//! Port of arr-sync's `probe.py`. A disk-owned episode is probed: its series
//! is added to sonarr-nzb if absent, the episode is monitored there and
//! searched. Disk stays the owner and keeps its file. The probe passes when
//! every gate holds:
//!
//! 1. the nzb file is imported;
//! 2. its quality is equal or better than the disk file's by the disk
//!    series' quality profile order (a later item is better);
//! 3. nzbvfs reports the file healthy on three full audits spanning 21 days.
//!
//! A passing probe then waits for a fresh sample audit that is healthy, and
//! only then swaps: disk unmonitored, nzb monitored, and the disk file
//! deleted through the Sonarr API, which needs a recycle bin unless the
//! setting is turned off. A failure in the delete cycle cancels the swap: the
//! disk monitor is restored and the nzb file unlinked. A probe that fails a
//! gate, or has not passed within 30 days, is dropped the same way.
//!
//! Rules this module keeps:
//!
//! - The whole cycle runs only when the ladder is at "apply" and "allow disk
//!   writes" and the swap-to-Usenet step is on ([`ProbeSettings::active`]).
//!   Otherwise no request of any kind reaches either instance. The disk
//!   client's own gate (`SonarrV3`, S1) is a second lock on the same door: a
//!   disk write it skips is an error here, never a silent success.
//! - A disk file is deleted only at the last step, after the three gates have
//!   passed (recorded as `gates_at`), after a healthy audit taken since
//!   `swap_at`, and only if it is the very file the gates judged.
//! - Progress is recorded in the catalogue: the step once it has run. A drop
//!   or cancel records its intent before its first write, so a restart
//!   finishes it. Each step checks the arr first, so
//!   a repeat writes nothing twice.
//! - The master flag is read before every step; off stops the swap where it is.
//! - Health fails closed; `tripped` means nothing acts.

use std::collections::BTreeMap;

use nzbvfs_arr::SonarrApi;
use nzbvfs_catalog::{Catalog, SwapState};
use serde_json::{Map, Value, json};

use crate::diskswap::{
    LOCK_SECS, SEARCH_RETRY_SECS, SwapError, applied, fields, find_by_id, geti, id_of, release_of,
    season_episode,
};
use crate::health::{
    HealthSource, Member, STATE_DEGRADED, STATE_HEALTHY, STATE_UNPLAYABLE, Snapshot,
};
use crate::metrics::Metrics;
use crate::plan::series_key;
use crate::syncer::ReadApi;

pub const DIR_TO_NZB: &str = "to_nzb";
/// Counts probes started per UTC day, apart from the swap cap.
pub const PROBE_COUNT: &str = "probe";
pub const PROBE_WINDOW_SECS: i64 = 30 * 86_400;

const STEPS: &[&str] = &[
    "probe_series",
    "probe_monitor",
    "probe_search",
    "probe_wait",
    "await_audit",
    "recycle_check",
    "swap_disk_unmonitor",
    "swap_nzb_monitor",
    "swap_delete",
];

#[derive(Debug, Clone)]
pub struct ProbeSettings {
    /// `apply` on and `dry-run` off.
    pub apply: bool,
    /// The ladder's "allow disk writes" step.
    pub allow_disk_writes: bool,
    /// The ladder's swap-to-Usenet step.
    pub swap_to_usenet: bool,
    pub max_swaps_per_day: u32,
    pub probes_per_day: u32,
    pub nzb_root_folder: Option<String>,
    pub nzb_quality_profile_id: Option<i64>,
    /// Refuse the disk delete when sonarr-disk has no recycle bin.
    pub require_recycle_bin: bool,
}

impl Default for ProbeSettings {
    fn default() -> Self {
        Self {
            apply: false,
            allow_disk_writes: false,
            swap_to_usenet: false,
            max_swaps_per_day: 20,
            probes_per_day: 3,
            nzb_root_folder: None,
            nzb_quality_profile_id: None,
            require_recycle_bin: true,
        }
    }
}

impl ProbeSettings {
    /// Both defaults are off. Anything less than all three and nothing runs.
    pub fn active(&self) -> bool {
        self.apply && self.allow_disk_writes && self.swap_to_usenet
    }
}

/// What one cycle did.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ProbeResult {
    pub started: u32,
    pub completed: u32,
    pub dropped: u32,
    pub refused: u32,
    pub tripped: bool,
    /// Rows whose step failed this cycle; logged, and the cycle went on.
    pub errors: u32,
    /// The flags were off: nothing was read or written.
    pub disabled: bool,
}

enum Next {
    Done,
    Wait,
    /// End the probe: restore the disk monitor if `restore_disk`, unlink the
    /// nzb file.
    Drop {
        reason: String,
        restore_disk: bool,
    },
}

pub struct ProbeCycle {
    pub disk: Box<dyn SonarrApi + Send + Sync>,
    pub nzb: Box<dyn SonarrApi + Send + Sync>,
    pub health: Box<dyn HealthSource>,
    pub catalog: Catalog,
    pub metrics: std::sync::Arc<Metrics>,
    pub settings: ProbeSettings,
    /// The live master flag, read before every step.
    pub enabled: Box<dyn Fn() -> bool + Send + Sync>,
    pub now: Box<dyn Fn() -> i64 + Send + Sync>,
}

type Row = nzbvfs_catalog::SwapRecord;

impl ProbeCycle {
    pub fn run_cycle(&self) -> Result<ProbeResult, SwapError> {
        let mut result = ProbeResult::default();
        if !(self.enabled)() || !self.settings.active() {
            result.disabled = true;
            return Ok(result);
        }
        let snapshot = self.health.snapshot()?;
        if snapshot.tripped {
            log::warn!("nzbvfs audit breaker is tripped; no probe acts this cycle");
            result.tripped = true;
            return Ok(result);
        }
        for row in self.catalog.active_swaps()? {
            if row.direction != DIR_TO_NZB {
                continue;
            }
            // One row's failure is recorded on the row; the others still run.
            if let Err(error) = self.run_row(
                &row.series_key,
                row.season,
                row.episode,
                &snapshot,
                &mut result,
            ) {
                result.errors += 1;
                log::warn!(
                    "probe row failed {}: {error}",
                    fields(&row.series_key, row.season, row.episode, None)
                );
            }
        }

        let now = (self.now)();
        let room = i64::from(self.settings.probes_per_day)
            - i64::from(self.catalog.swap_starts_today(PROBE_COUNT, now)?);
        if room > 0 && self.settings.nzb_root_folder.is_none() {
            log::warn!("the nzb root folder is not set; no new probe is started");
        } else if room > 0 {
            let limit = usize::try_from(room).unwrap_or(usize::MAX);
            for (key, series, episode) in self.candidates(limit)? {
                if i64::from(result.started) >= room || !(self.enabled)() {
                    break;
                }
                let Ok((season, number)) = season_episode(&episode) else {
                    continue;
                };
                match self.start(&key, &series, &episode) {
                    Ok(true) => {
                        result.started += 1;
                        if let Err(error) =
                            self.run_row(&key, season, number, &snapshot, &mut result)
                        {
                            result.errors += 1;
                            log::warn!(
                                "probe row failed {}: {error}",
                                fields(&key, season, number, None)
                            );
                        }
                    }
                    Ok(false) => {}
                    Err(error) => {
                        result.errors += 1;
                        log::warn!(
                            "probe start failed {}: {error}",
                            fields(&key, season, number, None)
                        );
                    }
                }
            }
        }
        Ok(result)
    }

    // ---- start ------------------------------------------------------------

    /// Up to `limit` disk-owned episodes with a file, not yet probed or locked.
    fn candidates(&self, limit: usize) -> Result<Vec<(String, Value, Value)>, SwapError> {
        candidate_episodes(&*self.disk, &self.catalog, (self.now)(), limit)
    }

    fn start(&self, key: &str, series: &Value, episode: &Value) -> Result<bool, SwapError> {
        let (season, number) = season_episode(episode)?;
        let now = (self.now)();
        let ctx = json!({
            "original_file_id": geti_of(episode, "episodeFileId"),
            "deadline": now + PROBE_WINDOW_SECS,
            "disk_series_id": id_of(series),
            "disk_episode_id": id_of(episode),
        });
        if !self
            .catalog
            .restart_swap(key, season, number, DIR_TO_NZB, &ctx.to_string(), now)?
        {
            return Ok(false);
        }
        self.catalog.count_swap_start(PROBE_COUNT, now)?;
        self.metrics
            .increment("to_nzb_total", &[("outcome", "probed")]);
        log::info!("probe started {}", fields(key, season, number, None));
        Ok(true)
    }

    // ---- advance ------------------------------------------------------------

    fn run_row(
        &self,
        key: &str,
        season: u32,
        episode: u32,
        snapshot: &Snapshot,
        result: &mut ProbeResult,
    ) -> Result<(), SwapError> {
        loop {
            if !(self.enabled)() {
                log::info!(
                    "sync is off; probe waits {}",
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
            let mut ctx = self.load_ctx(&row)?;
            // A recorded drop is finished before anything else runs.
            if let Some(reason) = ctx.get("drop_reason").and_then(Value::as_str) {
                let reason = reason.to_string();
                let restore = ctx.get("drop_restore") == Some(&Value::Bool(true));
                self.finish_drop(&row, &mut ctx, &reason, restore, result)?;
                return Ok(());
            }
            let next = if row.step.is_empty() {
                0
            } else {
                match STEPS.iter().position(|s| *s == row.step) {
                    Some(i) => i + 1,
                    None => {
                        let error = format!("unknown probe step {:?}", row.step);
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
            let Some(step) = STEPS.get(next).copied() else {
                self.catalog
                    .finish_swap(key, season, episode, SwapState::Done, (self.now)())?;
                return Ok(());
            };
            match self.step(step, &row, &mut ctx, snapshot, result) {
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
                    self.save_ctx(&row, &ctx)?;
                    self.catalog
                        .record_swap_step(key, season, episode, step, (self.now)())?;
                    if step == "swap_delete" {
                        ctx.insert("outcome".into(), json!("swapped"));
                        self.save_ctx(&row, &ctx)?;
                        self.catalog.finish_swap(
                            key,
                            season,
                            episode,
                            SwapState::Done,
                            (self.now)(),
                        )?;
                        result.completed += 1;
                        self.metrics
                            .increment("to_nzb_total", &[("outcome", "swapped")]);
                        return Ok(());
                    }
                }
                Ok(Next::Drop {
                    reason,
                    restore_disk,
                }) => {
                    // The intent is recorded before the first write.
                    ctx.insert("drop_reason".into(), json!(reason));
                    ctx.insert("drop_restore".into(), json!(restore_disk));
                    self.save_ctx(&row, &ctx)?;
                    self.finish_drop(&row, &mut ctx, &reason, restore_disk, result)?;
                    return Ok(());
                }
            }
        }
    }

    fn step(
        &self,
        step: &str,
        row: &Row,
        ctx: &mut Map<String, Value>,
        snapshot: &Snapshot,
        result: &mut ProbeResult,
    ) -> Result<Next, SwapError> {
        match step {
            "probe_series" => self.probe_series(row, ctx),
            "probe_monitor" => self.probe_monitor(ctx),
            "probe_search" => self.probe_search(row, ctx),
            "probe_wait" => self.probe_wait(row, ctx, snapshot),
            "await_audit" => self.await_audit(row, ctx, snapshot),
            "recycle_check" => self.recycle_check(row, ctx, result),
            "swap_disk_unmonitor" => self.swap_disk_unmonitor(ctx),
            "swap_nzb_monitor" => self.swap_nzb_monitor(ctx),
            "swap_delete" => self.swap_delete(row, ctx, snapshot),
            other => Err(SwapError::Other(format!("unknown probe step {other:?}"))),
        }
    }

    fn probe_series(&self, row: &Row, ctx: &mut Map<String, Value>) -> Result<Next, SwapError> {
        let found = self
            .nzb
            .list_series()?
            .into_iter()
            .find(|s| series_key(s) == row.series_key);
        let series = match found {
            Some(s) => s,
            None => self.add_nzb_series(&row.series_key)?,
        };
        let episodes = self.nzb.list_episodes(id_of(&series))?;
        let Some(episode) = episodes
            .iter()
            .find(|e| season_episode(e).ok() == Some((row.season, row.episode)))
        else {
            return Err(SwapError::Other(format!(
                "sonarr-nzb has no S{:02}E{:02}",
                row.season, row.episode
            )));
        };
        ctx.insert("nzb_series_id".into(), json!(id_of(&series)));
        ctx.insert("nzb_episode_id".into(), json!(id_of(episode)));
        Ok(Next::Done)
    }

    fn add_nzb_series(&self, key: &str) -> Result<Value, SwapError> {
        log::info!("adding series to sonarr-nzb key={key} unmonitored");
        let Some(tvdb) = key.strip_prefix("tvdb:") else {
            return Err(SwapError::Other(format!(
                "cannot add {key} to sonarr-nzb: no TVDB id"
            )));
        };
        let matched = self.nzb.lookup_series(key)?.into_iter().find(|s| {
            s.get("tvdbId")
                .map(|v| v.to_string().trim_matches('"').to_string())
                .as_deref()
                == Some(tvdb)
        });
        let Some(mut series) = matched else {
            return Err(SwapError::Other(format!(
                "sonarr-nzb lookup found no series for {key}"
            )));
        };
        let Some(root) = self.settings.nzb_root_folder.clone() else {
            return Err(SwapError::Other("the nzb root folder is not set".into()));
        };
        let profile = match self.settings.nzb_quality_profile_id {
            Some(p) => p,
            None => self
                .nzb
                .list_quality_profiles()?
                .first()
                .map(id_of)
                .ok_or_else(|| SwapError::Other("sonarr-nzb has no quality profile".into()))?,
        };
        if let Some(obj) = series.as_object_mut() {
            obj.insert("rootFolderPath".into(), json!(root));
            obj.insert("qualityProfileId".into(), json!(profile));
        }
        applied(self.nzb.add_series(&series)?)
    }

    fn nzb_episode(&self, ctx: &Map<String, Value>) -> Result<Option<Value>, SwapError> {
        let series = geti(ctx, "nzb_series_id");
        let episode = geti(ctx, "nzb_episode_id");
        if series == 0 || episode == 0 {
            return Ok(None);
        }
        Ok(find_by_id(&self.nzb.list_episodes(series)?, episode).cloned())
    }

    /// The nzb episode's current file, or `None` when it has none.
    fn nzb_file(&self, ctx: &Map<String, Value>) -> Result<Option<Value>, SwapError> {
        let Some(episode) = self.nzb_episode(ctx)? else {
            return Ok(None);
        };
        let file_id = geti_of(&episode, "episodeFileId");
        if episode.get("hasFile") != Some(&Value::Bool(true)) || file_id == 0 {
            return Ok(None);
        }
        Ok(self
            .nzb
            .list_episode_files(geti(ctx, "nzb_series_id"))?
            .into_iter()
            .find(|f| id_of(f) == file_id))
    }

    fn disk_episode(&self, ctx: &Map<String, Value>) -> Result<Option<Value>, SwapError> {
        Ok(find_by_id(
            &self.disk.list_episodes(geti(ctx, "disk_series_id"))?,
            geti(ctx, "disk_episode_id"),
        )
        .cloned())
    }

    fn disk_file(&self, ctx: &Map<String, Value>) -> Result<Option<Value>, SwapError> {
        let Some(episode) = self.disk_episode(ctx)? else {
            return Ok(None);
        };
        let file_id = geti_of(&episode, "episodeFileId");
        if file_id == 0 {
            return Ok(None);
        }
        Ok(self
            .disk
            .list_episode_files(geti(ctx, "disk_series_id"))?
            .into_iter()
            .find(|f| id_of(f) == file_id))
    }

    fn probe_monitor(&self, ctx: &Map<String, Value>) -> Result<Next, SwapError> {
        let Some(episode) = self.nzb_episode(ctx)? else {
            return Err(SwapError::Other(
                "sonarr-nzb episode vanished before it was monitored".into(),
            ));
        };
        if episode.get("monitored") != Some(&Value::Bool(true)) {
            applied(self.nzb.set_episode_monitored(&episode, true)?)?;
        }
        Ok(Next::Done)
    }

    fn probe_search(&self, row: &Row, ctx: &mut Map<String, Value>) -> Result<Next, SwapError> {
        if ctx.get("searched_at").and_then(Value::as_i64).is_none() {
            applied(self.nzb.search_episodes(&[geti(ctx, "nzb_episode_id")])?)?;
            log::info!(
                "probe search started {}",
                fields(&row.series_key, row.season, row.episode, None)
            );
            ctx.insert("searched_at".into(), json!((self.now)()));
        }
        Ok(Next::Done)
    }

    fn probe_wait(
        &self,
        row: &Row,
        ctx: &mut Map<String, Value>,
        snapshot: &Snapshot,
    ) -> Result<Next, SwapError> {
        let text = fields(&row.series_key, row.season, row.episode, None);
        match self.gate_verdict(ctx, snapshot)? {
            Verdict::Fail(reason) => Ok(Next::Drop {
                reason,
                restore_disk: false,
            }),
            Verdict::Pass => {
                log::info!("probe gates passed {text}");
                ctx.insert("gates_at".into(), json!((self.now)()));
                Ok(Next::Done)
            }
            Verdict::Wait(reason) => {
                if (self.now)() >= geti(ctx, "deadline") {
                    return Ok(Next::Drop {
                        reason: format!("gates not passed within 30 days: {reason}"),
                        restore_disk: false,
                    });
                }
                self.research_if_missing(ctx)?;
                log::info!("probe waiting {text}: {reason}");
                Ok(Next::Wait)
            }
        }
    }

    fn research_if_missing(&self, ctx: &mut Map<String, Value>) -> Result<(), SwapError> {
        let Some(episode) = self.nzb_episode(ctx)? else {
            return Ok(());
        };
        if episode.get("hasFile") == Some(&Value::Bool(true)) {
            return Ok(());
        }
        let now = (self.now)();
        if now - geti(ctx, "searched_at") >= SEARCH_RETRY_SECS {
            applied(self.nzb.search_episodes(&[geti(ctx, "nzb_episode_id")])?)?;
            ctx.insert("searched_at".into(), json!(now));
        }
        Ok(())
    }

    /// Wait for a sample audit that ran after the gates passed.
    fn await_audit(
        &self,
        row: &Row,
        ctx: &mut Map<String, Value>,
        snapshot: &Snapshot,
    ) -> Result<Next, SwapError> {
        let Some(file) = self.nzb_file(ctx)? else {
            return Ok(Next::Drop {
                reason: "nzb file gone before the swap".into(),
                restore_disk: false,
            });
        };
        let path = path_of(&file);
        let member = snapshot.get(&path);
        if ctx.get("release").is_none() && !path.is_empty() {
            let name = member
                .and_then(|m| m.release.clone())
                .or_else(|| release_of(&path));
            ctx.insert("release".into(), json!(name));
        }
        let Some(m) = member else {
            return Ok(Next::Wait);
        };
        if !checked_since(m, ctx.get("gates_at").and_then(Value::as_i64)) {
            return Ok(Next::Wait);
        }
        if m.state != STATE_HEALTHY {
            return Ok(Next::Drop {
                reason: format!("audit after the gates is {}", m.state),
                restore_disk: false,
            });
        }
        log::info!(
            "sample audit healthy {}",
            fields(&row.series_key, row.season, row.episode, None)
        );
        Ok(Next::Done)
    }

    fn recycle_check(
        &self,
        row: &Row,
        ctx: &mut Map<String, Value>,
        result: &mut ProbeResult,
    ) -> Result<Next, SwapError> {
        let text = fields(&row.series_key, row.season, row.episode, None);
        if self.settings.require_recycle_bin && !self.disk.recycle_bin_configured()? {
            log::warn!(
                "swap refused: sonarr-disk has no recycle bin {text}; turn the recycle bin \
                 requirement off to allow deletes without one"
            );
            self.metrics
                .increment("swap_refused_total", &[("reason", "recycle_bin_missing")]);
            self.metrics
                .increment("to_nzb_total", &[("outcome", "refused")]);
            result.refused += 1;
            return Ok(Next::Wait);
        }
        let now = (self.now)();
        if ctx.get("counted") != Some(&Value::Bool(true)) {
            if self.catalog.swap_starts_today(DIR_TO_NZB, now)? >= self.settings.max_swaps_per_day {
                log::warn!("daily swap cap reached; swap to nzb deferred {text}");
                return Ok(Next::Wait);
            }
            self.catalog.count_swap_start(DIR_TO_NZB, now)?;
            ctx.insert("counted".into(), json!(true));
        }
        // The delete must see an audit checked after this moment, not one from
        // before a hold.
        ctx.insert("swap_at".into(), json!(now));
        Ok(Next::Done)
    }

    fn swap_disk_unmonitor(&self, ctx: &Map<String, Value>) -> Result<Next, SwapError> {
        let Some(episode) = self.disk_episode(ctx)? else {
            return Err(SwapError::Other(
                "sonarr-disk episode vanished before it was unmonitored".into(),
            ));
        };
        if episode.get("monitored") == Some(&Value::Bool(true)) {
            applied(self.disk.set_episode_monitored(&episode, false)?)?;
        }
        Ok(Next::Done)
    }

    fn swap_nzb_monitor(&self, ctx: &Map<String, Value>) -> Result<Next, SwapError> {
        let Some(episode) = self.nzb_episode(ctx)? else {
            return Err(SwapError::Other(
                "sonarr-nzb episode vanished before it was monitored".into(),
            ));
        };
        if episode.get("monitored") != Some(&Value::Bool(true)) {
            applied(self.nzb.set_episode_monitored(&episode, true)?)?;
        }
        Ok(Next::Done)
    }

    /// Delete the probed disk file, after an audit checked since `swap_at` is
    /// healthy. The only place a disk file is deleted.
    fn swap_delete(
        &self,
        row: &Row,
        ctx: &mut Map<String, Value>,
        snapshot: &Snapshot,
    ) -> Result<Next, SwapError> {
        // Belt and braces: the step order already guarantees both. A row
        // without them never deletes.
        let (Some(_gates_at), Some(swap_at)) = (
            ctx.get("gates_at").and_then(Value::as_i64),
            ctx.get("swap_at").and_then(Value::as_i64),
        ) else {
            return Ok(Next::Drop {
                reason: "gates were never recorded as passed; not deleting".into(),
                restore_disk: true,
            });
        };
        let Some(file) = self.nzb_file(ctx)? else {
            return Ok(Next::Drop {
                reason: "nzb file gone before the delete".into(),
                restore_disk: true,
            });
        };
        let Some(member) = snapshot.get(&path_of(&file)) else {
            return Ok(Next::Wait);
        };
        if !checked_since(member, Some(swap_at)) {
            return Ok(Next::Wait);
        }
        if member.state != STATE_HEALTHY {
            return Ok(Next::Drop {
                reason: format!("sample audit in the delete cycle is {}", member.state),
                restore_disk: true,
            });
        }
        let Some(episode) = self.disk_episode(ctx)? else {
            return Err(SwapError::Other(
                "sonarr-disk episode vanished before its file was deleted".into(),
            ));
        };
        let file_id = geti_of(&episode, "episodeFileId");
        let probed = geti(ctx, "original_file_id");
        // 0 is a restart after the delete ran but before it was recorded.
        if file_id != 0 && file_id != probed {
            return Ok(Next::Drop {
                reason: format!("disk file is {file_id}, not the probed {probed}; not deleting"),
                restore_disk: true,
            });
        }
        let present = self
            .disk
            .list_episode_files(geti(ctx, "disk_series_id"))?
            .iter()
            .any(|f| id_of(f) == file_id);
        if file_id != 0 && present {
            applied(self.disk.delete_episode_file(file_id)?)?;
        }
        self.catalog.lock_episode(
            &row.series_key,
            row.season,
            row.episode,
            (self.now)() + LOCK_SECS,
        )?;
        log::info!(
            "swap to nzb complete {}",
            fields(&row.series_key, row.season, row.episode, None)
        );
        Ok(Next::Done)
    }

    // ---- cancel and drop ------------------------------------------------------

    /// End a probe: restore the disk monitor if it was cleared, unlink the nzb
    /// file. Every write checks the state first, so a restart that repeats the
    /// drop does nothing twice.
    fn finish_drop(
        &self,
        row: &Row,
        ctx: &mut Map<String, Value>,
        reason: &str,
        restore_disk: bool,
        result: &mut ProbeResult,
    ) -> Result<(), SwapError> {
        if restore_disk
            && let Some(episode) = self.disk_episode(ctx)?
            && episode.get("monitored") != Some(&Value::Bool(true))
        {
            applied(self.disk.set_episode_monitored(&episode, true)?)?;
        }
        if let Some(episode) = self.nzb_episode(ctx)? {
            let file_id = geti_of(&episode, "episodeFileId");
            let series_id = geti(ctx, "nzb_series_id");
            if file_id != 0
                && self
                    .nzb
                    .list_episode_files(series_id)?
                    .iter()
                    .any(|f| id_of(f) == file_id)
            {
                applied(self.nzb.delete_episode_file(file_id)?)?;
            }
            if episode.get("monitored") == Some(&Value::Bool(true)) {
                applied(self.nzb.set_episode_monitored(&episode, false)?)?;
            }
        }
        let now = (self.now)();
        self.catalog
            .lock_episode(&row.series_key, row.season, row.episode, now + LOCK_SECS)?;
        ctx.insert("outcome".into(), json!("dropped"));
        self.save_ctx(row, ctx)?;
        self.catalog
            .record_swap_error(&row.series_key, row.season, row.episode, reason, now)?;
        self.catalog.finish_swap(
            &row.series_key,
            row.season,
            row.episode,
            SwapState::Cancelled,
            now,
        )?;
        result.dropped += 1;
        self.metrics
            .increment("to_nzb_total", &[("outcome", "dropped")]);
        log::warn!(
            "probe dropped {}: {reason}",
            fields(&row.series_key, row.season, row.episode, None)
        );
        Ok(())
    }

    // ---- gates ---------------------------------------------------------------

    fn gate_verdict(
        &self,
        ctx: &Map<String, Value>,
        snapshot: &Snapshot,
    ) -> Result<Verdict, SwapError> {
        let Some(episode) = self.nzb_episode(ctx)? else {
            return Ok(Verdict::Fail("nzb episode gone".into()));
        };
        let nzb_file = self.nzb_file(ctx)?;
        let (true, Some(nzb_file)) = (episode.get("hasFile") == Some(&Value::Bool(true)), nzb_file)
        else {
            return Ok(Verdict::Wait("nzb file not imported yet".into()));
        };
        let Some(disk_file) = self.disk_file(ctx)? else {
            return Ok(Verdict::Fail("disk file gone".into()));
        };
        if !self.quality_ok(ctx, &nzb_file, &disk_file)? {
            return Ok(Verdict::Fail(
                "nzb quality is below the disk file's in the disk profile".into(),
            ));
        }
        let Some(member) = snapshot.get(&path_of(&nzb_file)) else {
            return Ok(Verdict::Wait("not audited by nzbvfs yet".into()));
        };
        if member.state == STATE_DEGRADED || member.state == STATE_UNPLAYABLE {
            return Ok(Verdict::Fail(format!(
                "nzbvfs reports the file {}",
                member.state
            )));
        }
        if !member.clean_for_probe() {
            return Ok(Verdict::Wait(
                "fewer than three clean full audits spanning 21 days".into(),
            ));
        }
        Ok(Verdict::Pass)
    }

    fn quality_ok(
        &self,
        ctx: &Map<String, Value>,
        nzb_file: &Value,
        disk_file: &Value,
    ) -> Result<bool, SwapError> {
        let Some(series) =
            find_by_id(&self.disk.list_series()?, geti(ctx, "disk_series_id")).cloned()
        else {
            return Ok(false);
        };
        let profile_id = geti_of(&series, "qualityProfileId");
        let profiles = self.disk.list_quality_profiles()?;
        let Some(profile) = find_by_id(&profiles, profile_id) else {
            return Ok(false);
        };
        let order = quality_order(profile);
        Ok(
            match (
                quality_id(nzb_file).and_then(|q| order.get(&q)),
                quality_id(disk_file).and_then(|q| order.get(&q)),
            ) {
                (Some(n), Some(d)) => n >= d,
                _ => false,
            },
        )
    }

    // ---- context --------------------------------------------------------------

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
}

/// Disk-owned episodes with a file, not yet probed or locked, in a fixed
/// order, stopping once `limit` are found so a cap of 1-3 probes does not list
/// every series. Reads only.
pub(crate) fn candidate_episodes<A: ReadApi + ?Sized>(
    disk: &A,
    catalog: &Catalog,
    now: i64,
    limit: usize,
) -> Result<Vec<(String, Value, Value)>, SwapError> {
    let mut out = Vec::new();
    if limit == 0 {
        return Ok(out);
    }
    let mut all = disk.list_series()?;
    all.sort_by_key(series_key);
    for series in all {
        let key = series_key(&series);
        if !key.starts_with("tvdb:") {
            continue;
        }
        let mut episodes: Vec<Value> = disk
            .list_episodes(id_of(&series))?
            .into_iter()
            .filter(|e| {
                e.get("hasFile") == Some(&Value::Bool(true))
                    && e.get("monitored") == Some(&Value::Bool(true))
                    && geti_of(e, "episodeFileId") != 0
            })
            .collect();
        episodes.sort_by_key(|e| season_episode(e).unwrap_or((u32::MAX, u32::MAX)));
        for episode in episodes {
            let Ok((season, number)) = season_episode(&episode) else {
                continue;
            };
            if catalog.swap(&key, season, number)?.is_some() {
                continue;
            }
            if catalog.episode_locked(&key, season, number, now)? {
                continue;
            }
            out.push((key.clone(), series.clone(), episode));
            if out.len() >= limit {
                return Ok(out);
            }
        }
    }
    Ok(out)
}

/// nzb episode ids of the open to-nzb probes, for the planner: a probe's
/// nzb episode is never resolved. Catalogue reads only.
pub(crate) fn open_probe_episode_ids(
    catalog: &Catalog,
) -> Result<std::collections::BTreeSet<i64>, SwapError> {
    let mut ids = std::collections::BTreeSet::new();
    for row in catalog.active_swaps()? {
        if row.direction != DIR_TO_NZB {
            continue;
        }
        let text = catalog.swap_ctx(&row.series_key, row.season, row.episode)?;
        if let Ok(Value::Object(ctx)) = serde_json::from_str::<Value>(&text)
            && let Some(id) = ctx.get("nzb_episode_id").and_then(Value::as_i64)
        {
            ids.insert(id);
        }
    }
    Ok(ids)
}

/// Dry-run preview of the probe: reads only, logs what a live cycle would
/// start. `disk` and `nzb` are the GET-only slice, so nothing here can write,
/// and the catalogue is only read (the day's count is not bumped).
pub(crate) fn preview_probes<D, N>(
    disk: &D,
    nzb: &N,
    catalog: &Catalog,
    probes_per_day: u32,
    nzb_root_folder: Option<&str>,
    now: i64,
) -> Result<usize, SwapError>
where
    D: ReadApi + ?Sized,
    N: ReadApi + ?Sized,
{
    let room = i64::from(probes_per_day) - i64::from(catalog.swap_starts_today(PROBE_COUNT, now)?);
    if room <= 0 {
        return Ok(0);
    }
    if nzb_root_folder.is_none() {
        log::warn!("dry-run probe: the nzb root folder is not set; no probe would start");
        return Ok(0);
    }
    let candidates = candidate_episodes(
        disk,
        catalog,
        now,
        usize::try_from(room).unwrap_or(usize::MAX),
    )?;
    if candidates.is_empty() {
        return Ok(0);
    }
    let nzb_keys: Vec<String> = nzb.list_series()?.iter().map(series_key).collect();
    for (key, _series, episode) in &candidates {
        let Ok((season, number)) = season_episode(episode) else {
            continue;
        };
        log::info!(
            "dry-run probe would start {} add_series={} then=monitor,search",
            fields(key, season, number, None),
            !nzb_keys.contains(key)
        );
    }
    Ok(candidates.len())
}

enum Verdict {
    Pass,
    Wait(String),
    Fail(String),
}

fn geti_of(v: &Value, name: &str) -> i64 {
    v.get(name).and_then(Value::as_i64).unwrap_or(0)
}

fn path_of(file: &Value) -> String {
    file.get("path")
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_string()
}

fn checked_since(member: &Member, since: Option<i64>) -> bool {
    matches!((member.checked_at, since), (Some(c), Some(s)) if c >= s)
}

/// Rank each quality id by its place in the profile: a later item is better.
fn quality_order(profile: &Value) -> BTreeMap<i64, usize> {
    fn walk(items: Option<&Value>, ids: &mut Vec<i64>) {
        for item in items.and_then(Value::as_array).into_iter().flatten() {
            if let Some(id) = item
                .get("quality")
                .and_then(|q| q.get("id"))
                .and_then(Value::as_i64)
            {
                ids.push(id);
            }
            walk(item.get("items"), ids);
        }
    }
    let mut ids = Vec::new();
    walk(profile.get("items"), &mut ids);
    ids.into_iter()
        .enumerate()
        .map(|(rank, id)| (id, rank))
        .collect()
}

/// `quality.quality.id` of an episode file.
fn quality_id(file: &Value) -> Option<i64> {
    file.get("quality")?.get("quality")?.get("id")?.as_i64()
}

#[cfg(test)]
mod tests {
    use super::*;
    use nzbvfs_arr::ArrError;
    use std::cell::Cell;

    struct Fake {
        calls: Cell<usize>,
    }
    impl ReadApi for Fake {
        fn list_series(&self) -> Result<Vec<Value>, ArrError> {
            Ok((1..=10)
                .map(|n| json!({"id": n, "tvdbId": n, "title": format!("S{n}")}))
                .collect())
        }
        fn list_tags(&self) -> Result<Vec<Value>, ArrError> {
            Ok(vec![])
        }
        fn list_episodes(&self, series_id: i64) -> Result<Vec<Value>, ArrError> {
            self.calls.set(self.calls.get() + 1);
            Ok(vec![json!({"id": series_id * 10, "seriesId": series_id,
                "seasonNumber": 1, "episodeNumber": 1, "hasFile": true,
                "monitored": true, "episodeFileId": 5})])
        }
    }

    #[test]
    fn candidates_stop_at_the_limit() {
        let catalog = Catalog::open_in_memory().unwrap();
        catalog.enable_sync_schema().unwrap();
        let fake = Fake {
            calls: Cell::new(0),
        };
        let out = candidate_episodes(&fake, &catalog, 1_800_000_000, 2).unwrap();
        assert_eq!(out.len(), 2);
        assert_eq!(fake.calls.get(), 2, "later series are not listed");
        assert!(
            candidate_episodes(&fake, &catalog, 0, 0)
                .unwrap()
                .is_empty()
        );
    }
}
