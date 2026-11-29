use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread::JoinHandle;
use std::time::Duration;

use nzbvfs_arr::{ArrError, SonarrApi};
use nzbvfs_catalog::{Catalog, CatalogError, MirrorArr};
use serde_json::Value;

use crate::diskswap::SwapError;
use crate::import::{ImportError, ImportReport};
use crate::metrics::Metrics;
use crate::plan::{EpisodeLists, Plan, PlanningError, plan_cycle_mirrored, series_key};
use crate::probe::{open_probe_episode_ids, preview_probes};

/// The GET-only slice of the Arr client. No write method exists here, so the
/// dry-run task cannot POST, PUT or DELETE.
pub trait ReadApi {
    fn list_series(&self) -> Result<Vec<Value>, ArrError>;
    fn list_tags(&self) -> Result<Vec<Value>, ArrError>;
    fn list_episodes(&self, series_id: i64) -> Result<Vec<Value>, ArrError>;
}

impl<T: SonarrApi + ?Sized> ReadApi for T {
    fn list_series(&self) -> Result<Vec<Value>, ArrError> {
        SonarrApi::list_series(self)
    }
    fn list_tags(&self) -> Result<Vec<Value>, ArrError> {
        SonarrApi::list_tags(self)
    }
    fn list_episodes(&self, series_id: i64) -> Result<Vec<Value>, ArrError> {
        SonarrApi::list_episodes(self, series_id)
    }
}

#[derive(Debug)]
pub enum SyncError {
    Arr(ArrError),
    Planning(PlanningError),
    Probe(SwapError),
    Catalog(CatalogError),
}

impl fmt::Display for SyncError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            SyncError::Arr(e) => write!(f, "{e}"),
            SyncError::Planning(e) => write!(f, "{e}"),
            SyncError::Probe(e) => write!(f, "{e}"),
            SyncError::Catalog(e) => write!(f, "{e}"),
        }
    }
}
impl std::error::Error for SyncError {}
impl From<ArrError> for SyncError {
    fn from(e: ArrError) -> Self {
        SyncError::Arr(e)
    }
}
impl From<SwapError> for SyncError {
    fn from(e: SwapError) -> Self {
        SyncError::Probe(e)
    }
}
impl From<PlanningError> for SyncError {
    fn from(e: PlanningError) -> Self {
        SyncError::Planning(e)
    }
}
impl From<CatalogError> for SyncError {
    fn from(e: CatalogError) -> Self {
        SyncError::Catalog(e)
    }
}

/// Outcome of one dry-run cycle. Nothing is tagged or resolved.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CycleResult {
    pub shared: usize,
    pub actions: usize,
    pub tagged: usize,
    pub episodes_resolved: usize,
}

/// Settings for the dry-run probe preview (reads and logs only).
#[derive(Debug, Clone)]
pub struct ProbePreview {
    pub probes_per_day: u32,
    pub nzb_root_folder: Option<String>,
}

/// The follow-new step (WI-4945): one import run over the disk series, called
/// once per cycle.
pub type FollowNew = Box<dyn Fn() -> Result<ImportReport, ImportError> + Send + Sync>;

/// The daily-cap mirror search (WI-4955, B1), called once per cycle with the
/// cycle's unix time. It searches each arr's pending mirror titles within the
/// day's cap.
pub type MirrorSearch = Box<dyn Fn(i64) -> Result<(), ImportError> + Send + Sync>;

/// One Sonarr disk/nzb pair, dry-run only.
pub struct PairSyncer {
    pub disk: Box<dyn ReadApi + Send + Sync>,
    pub nzb: Box<dyn ReadApi + Send + Sync>,
    pub metrics: Arc<Metrics>,
    pub tag_disk: String,
    pub tag_nzb: String,
    pub probes: BTreeSet<i64>,
    /// When set, open to-nzb probe rows are read from the catalogue each cycle
    /// and added to `probes` for the planner. Catalogue reads only.
    pub catalog: Option<Catalog>,
    /// When set (with `catalog`), log the probes a live cycle would start.
    pub probe_preview: Option<ProbePreview>,
    /// When set, run once per cycle after planning (WI-4945). `None` when the
    /// setting is off or the ladder is not at apply, so no import call is made.
    pub follow_new: Option<FollowNew>,
    /// When set, run once per cycle after the follow-new step (WI-4955, B1).
    /// `None` when there is no catalogue to search from.
    pub mirror_search: Option<MirrorSearch>,
}

/// Keep one log record on one line even when a title carries controls.
fn log_text(v: &str) -> String {
    v.split_whitespace().collect::<Vec<_>>().join(" ")
}

fn join_or_dash(v: &[String]) -> String {
    if v.is_empty() {
        "-".into()
    } else {
        log_text(&v.join(","))
    }
}

impl PairSyncer {
    pub fn run_cycle(&self) -> Result<CycleResult, SyncError> {
        self.run_cycle_plan().map(|(r, _)| r)
    }

    /// One cycle, also returning the plan it made (for the Sync page).
    pub fn run_cycle_plan(&self) -> Result<(CycleResult, Plan), SyncError> {
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0, |d| d.as_secs() as i64);
        self.run_cycle_plan_at(now)
    }

    /// As [`Self::run_cycle_plan`], with the cycle's unix time given. The
    /// search cap counts against the UTC day of `now`.
    pub fn run_cycle_plan_at(&self, now: i64) -> Result<(CycleResult, Plan), SyncError> {
        let disk_series = self.disk.list_series()?;
        let nzb_series = self.nzb.list_series()?;
        let disk_tags = self.disk.list_tags()?;
        let nzb_tags = self.nzb.list_tags()?;
        let episodes = self.read_shared_episodes(&disk_series, &nzb_series)?;
        let mut probes = self.probes.clone();
        let mut mirrored = BTreeSet::new();
        if let Some(catalog) = &self.catalog {
            probes.extend(open_probe_episode_ids(catalog)?);
            mirrored = mirrored_tvdb_ids(catalog, &nzb_series)?;
        }
        let plan = plan_cycle_mirrored(
            &disk_series,
            &nzb_series,
            &disk_tags,
            &nzb_tags,
            &self.tag_disk,
            &self.tag_nzb,
            &episodes,
            &probes,
            &mirrored,
        )?;

        for s in &plan.shared {
            self.metrics
                .increment("shared_series_total", &[("pair", "sonarr")]);
            log::info!(
                "shared key={} title={} disk_id={} nzb_id={} disk_files={} nzb_files={} action=per-episode",
                s.key,
                log_text(&s.title),
                s.disk_id,
                s.nzb_id,
                s.disk_episode_files,
                s.nzb_episode_files
            );
        }
        for a in &plan.actions {
            self.metrics
                .increment("dry_run_actions_total", &[("pair", "sonarr")]);
            log::info!(
                "dry-run planned key={} side={} title={} add={} remove={}",
                a.key,
                a.side,
                log_text(&a.title),
                join_or_dash(&a.add_tags),
                join_or_dash(&a.remove_tags)
            );
        }
        for m in &plan.mirrored {
            log::info!(
                "dry-run episode key={} title={} S{:02}E{:02} action=mirrored",
                m.key,
                log_text(&m.title),
                m.season,
                m.episode
            );
        }
        for e in &plan.episode_actions {
            self.metrics
                .increment("dry_run_actions_total", &[("pair", "sonarr")]);
            log::info!(
                "dry-run planned episode key={} title={} S{:02}E{:02} owner={} unmonitor={}",
                e.key,
                log_text(&e.title),
                e.season,
                e.episode,
                e.owner,
                e.side
            );
        }
        if let (Some(catalog), Some(preview)) = (&self.catalog, &self.probe_preview) {
            // A preview failure must not fail the planning cycle.
            if let Err(e) = preview_probes(
                &*self.disk,
                &*self.nzb,
                catalog,
                preview.probes_per_day,
                preview.nzb_root_folder.as_deref(),
                now,
            ) {
                log::warn!("dry-run probe preview failed: {e}");
            }
        }
        if let Some(follow) = &self.follow_new {
            // A failed import is logged and retried next cycle; it does not
            // fail planning.
            match follow() {
                Ok(report) => log::info!(
                    "follow-new import added={} mirrored_existing={} blocked={}",
                    report.added.len(),
                    report.mirrored_existing.len(),
                    report.plan.blocked.len()
                ),
                Err(e) => log::warn!("follow-new import failed: {e}"),
            }
        }
        if let Some(search) = &self.mirror_search {
            // A failed search leaves its titles pending; the next cycle retries.
            if let Err(e) = search(now) {
                log::warn!("mirror search failed: {e}");
            }
        }
        let result = CycleResult {
            shared: plan.shared.len(),
            actions: plan.actions.len() + plan.episode_actions.len(),
            tagged: 0,
            episodes_resolved: 0,
        };
        Ok((result, plan))
    }

    /// Episodes for series on both sides. Reads only.
    fn read_shared_episodes(
        &self,
        disk_series: &[Value],
        nzb_series: &[Value],
    ) -> Result<EpisodeLists, ArrError> {
        let ids = |s: &[Value]| -> BTreeMap<String, i64> {
            s.iter()
                .map(|v| {
                    (
                        series_key(v),
                        v.get("id").and_then(Value::as_i64).unwrap_or(0),
                    )
                })
                .collect()
        };
        let (d, n) = (ids(disk_series), ids(nzb_series));
        let mut out = EpisodeLists::new();
        for (key, disk_id) in &d {
            if let Some(nzb_id) = n.get(key) {
                out.insert(
                    key.clone(),
                    (
                        self.disk.list_episodes(*disk_id)?,
                        self.nzb.list_episodes(*nzb_id)?,
                    ),
                );
            }
        }
        Ok(out)
    }
}

/// Tvdb ids of the nzb series the mirror set holds (WI-4941). Only nzb
/// series are checked: the import adds mirrored titles to nzb. Catalogue
/// reads only.
fn mirrored_tvdb_ids(
    catalog: &Catalog,
    nzb_series: &[Value],
) -> Result<BTreeSet<i64>, CatalogError> {
    let mut ids = BTreeSet::new();
    for series in nzb_series {
        let tvdb = series.get("tvdbId").and_then(Value::as_i64).unwrap_or(0);
        // A tvdb id past u32 cannot be in the mirror set.
        let Ok(external) = u32::try_from(tvdb) else {
            continue;
        };
        if tvdb != 0 && catalog.is_mirrored(MirrorArr::Sonarr, external)? {
            ids.insert(tvdb);
        }
    }
    Ok(ids)
}

/// Run the dry-run cycle on an interval in a background thread. The thread
/// stops when `stop` is set; a failed cycle is logged and the next one runs.
pub fn spawn_dry_run(
    syncer: PairSyncer,
    interval: Duration,
    stop: Arc<AtomicBool>,
) -> JoinHandle<()> {
    spawn_dry_run_with(syncer, interval, stop, Box::new(|_| {}))
}

/// As [`spawn_dry_run`], calling `on_plan` after each successful cycle.
pub fn spawn_dry_run_with(
    syncer: PairSyncer,
    interval: Duration,
    stop: Arc<AtomicBool>,
    mut on_plan: Box<dyn FnMut(&Plan) + Send>,
) -> JoinHandle<()> {
    std::thread::spawn(move || {
        while !stop.load(Ordering::Relaxed) {
            match syncer.run_cycle_plan() {
                Ok((r, plan)) => {
                    log::info!(
                        "sync dry-run cycle shared={} planned={}",
                        r.shared,
                        r.actions
                    );
                    on_plan(&plan);
                }
                Err(e) => log::warn!("sync dry-run cycle failed: {e}"),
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

#[cfg(test)]
mod tests {
    use std::sync::Mutex;
    use std::sync::atomic::AtomicUsize;

    use nzbvfs_arr::Written;
    use nzbvfs_catalog::ExternalSource;
    use serde_json::json;

    use super::*;
    use crate::import::{ImportMode, ImportSearch, MirrorKind, run_search_cycle};

    /// Reads nothing: both instances are empty.
    struct Empty;

    impl ReadApi for Empty {
        fn list_series(&self) -> Result<Vec<Value>, ArrError> {
            Ok(vec![])
        }
        fn list_tags(&self) -> Result<Vec<Value>, ArrError> {
            Ok(vec![])
        }
        fn list_episodes(&self, _series_id: i64) -> Result<Vec<Value>, ArrError> {
            Ok(vec![])
        }
    }

    fn syncer(follow_new: Option<FollowNew>) -> PairSyncer {
        PairSyncer {
            disk: Box::new(Empty),
            nzb: Box::new(Empty),
            metrics: Arc::new(Metrics::new()),
            tag_disk: "owner-disk".into(),
            tag_nzb: "owner-nzb".into(),
            probes: BTreeSet::new(),
            catalog: None,
            probe_preview: None,
            follow_new,
            mirror_search: None,
        }
    }

    #[test]
    fn follow_new_off_makes_no_import_call() {
        // No hook (setting off or not at apply): the cycle plans and succeeds.
        let s = syncer(None);
        s.run_cycle().expect("cycle without the import step");
    }

    #[test]
    fn follow_new_runs_once_per_cycle() {
        let calls = Arc::new(AtomicUsize::new(0));
        let counter = calls.clone();
        let s = syncer(Some(Box::new(move || {
            counter.fetch_add(1, Ordering::SeqCst);
            Ok(ImportReport::default())
        })));
        s.run_cycle().expect("first cycle");
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        s.run_cycle().expect("second cycle");
        assert_eq!(calls.load(Ordering::SeqCst), 2);
    }

    #[test]
    fn follow_new_error_does_not_fail_the_cycle() {
        let s = syncer(Some(Box::new(|| Err(ImportError::SyncOff))));
        s.run_cycle().expect("an import error is logged, not returned");
    }

    /// One arr with fixed series and episodes.
    #[derive(Default)]
    struct Arr {
        series: Vec<Value>,
        episodes: Vec<Value>,
    }

    impl ReadApi for Arr {
        fn list_series(&self) -> Result<Vec<Value>, ArrError> {
            Ok(self.series.clone())
        }
        fn list_tags(&self) -> Result<Vec<Value>, ArrError> {
            Ok(vec![])
        }
        fn list_episodes(&self, _series_id: i64) -> Result<Vec<Value>, ArrError> {
            Ok(self.episodes.clone())
        }
    }

    fn sonarr_episode(id: i64, has_file: bool) -> Value {
        json!({
            "id": id,
            "seasonNumber": 1,
            "episodeNumber": 1,
            "monitored": true,
            "hasFile": has_file,
        })
    }

    /// One series on both sides (tvdb 100). The disk holds the episode file and
    /// nzb wants it, so the episode is a conflict unless the series is mirrored.
    fn pair(catalog: Option<Catalog>) -> PairSyncer {
        let show = |id: i64| json!({"id": id, "tvdbId": 100, "title": "Show", "tags": []});
        PairSyncer {
            disk: Box::new(Arr {
                series: vec![show(1)],
                episodes: vec![sonarr_episode(10, true)],
            }),
            nzb: Box::new(Arr {
                series: vec![show(2)],
                episodes: vec![sonarr_episode(20, false)],
            }),
            metrics: Arc::new(Metrics::new()),
            tag_disk: "owner-disk".into(),
            tag_nzb: "owner-nzb".into(),
            probes: BTreeSet::new(),
            catalog,
            probe_preview: None,
            follow_new: None,
            mirror_search: None,
        }
    }

    fn sync_catalog() -> Catalog {
        let c = Catalog::open_in_memory().expect("open");
        c.enable_sync_schema().expect("schema");
        c
    }

    fn day_9am() -> i64 {
        crate::time::parse_iso("2026-11-29T09:00:00Z").expect("time")
    }

    #[test]
    fn mirror_set_feeds_the_episode_planner_in_a_sync_cycle() {
        let c = sync_catalog();
        // Not mirrored: the conflict resolves to one owner action.
        let (_, before) = pair(Some(c.clone()))
            .run_cycle_plan_at(day_9am())
            .expect("cycle");
        assert_eq!(before.episode_actions.len(), 1);
        assert!(before.mirrored.is_empty());

        // Mirrored by tvdb id: the same conflict is skipped and reported.
        c.add_mirror_item(
            MirrorArr::Sonarr,
            ExternalSource::Tvdb,
            100,
            2,
            day_9am(),
        )
        .expect("add");
        let (_, after) = pair(Some(c.clone()))
            .run_cycle_plan_at(day_9am())
            .expect("cycle");
        assert!(after.episode_actions.is_empty());
        assert_eq!(after.mirrored.len(), 1);
    }

    /// Records the nzb ids searched, oldest first.
    #[derive(Default)]
    struct Searches(Mutex<Vec<i64>>);

    impl ImportSearch for Searches {
        fn search(&self, nzb_arr_id: i64) -> Result<Written<Value>, ArrError> {
            self.0.lock().expect("lock").push(nzb_arr_id);
            Ok(Written::Applied(json!({"id": nzb_arr_id})))
        }
    }

    #[test]
    fn search_cycle_inside_the_sync_cycle_resets_at_the_utc_day() {
        let c = sync_catalog();
        for n in 1..=5u32 {
            c.add_mirror_item(
                MirrorArr::Sonarr,
                ExternalSource::Tvdb,
                100 + n,
                500 + n,
                day_9am() + i64::from(n) * 60,
            )
            .expect("add");
        }
        let searches = Arc::new(Searches::default());
        let (hook_catalog, hook_searches) = (c.clone(), searches.clone());
        let mut s = pair(Some(c.clone()));
        s.mirror_search = Some(Box::new(move |now| {
            run_search_cycle(
                MirrorKind::Series,
                2,
                ImportMode::Apply,
                &hook_catalog,
                &*hook_searches,
                now,
            )
            .map(|_| ())
        }));

        s.run_cycle_plan_at(day_9am()).expect("morning cycle");
        assert_eq!(*searches.0.lock().expect("lock"), vec![501, 502]);

        // Same UTC day: the cap of 2 is spent, so the next cycle searches nothing.
        let evening = crate::time::parse_iso("2026-11-29T17:00:00Z").expect("time");
        s.run_cycle_plan_at(evening).expect("evening cycle");
        assert_eq!(searches.0.lock().expect("lock").len(), 2);

        // Next UTC day: the cap is back, and the next oldest titles go.
        let next_day = crate::time::parse_iso("2026-11-30T00:30:00Z").expect("time");
        s.run_cycle_plan_at(next_day).expect("next-day cycle");
        assert_eq!(*searches.0.lock().expect("lock"), vec![501, 502, 503, 504]);
    }
}
