//! Library import planner: a pure diff of the disk library against the nzb
//! library (WI-4942, design `library-import-2026-11-29.md` §3 step 1).
//!
//! The planner (`plan_import`) does no I/O. The caller lists both instances and
//! both quality-profile sets and passes them in. The planner returns what to
//! add, what is already present, and what is blocked. It writes nothing and
//! calls nothing.
//!
//! The executor (WI-4943, I3a, design §3 step 2) runs that plan on request.
//! [`request_import_series`] is the entry point: with the sync flag off it
//! returns [`ImportError::SyncOff`] before any arr is built or contacted. In
//! dry-run it returns the plan only. On apply, each `to_add` title is created on
//! nzb, monitored and without a search, and recorded in the mirror set before
//! the next title is added. Already-present titles that are not yet mirrored
//! are recorded too. The first arr error stops the run and is returned. A rerun
//! plans again from the arrs, so titles already added are found present and
//! only the rest are added. The disk side is only read.

use std::collections::{HashMap, HashSet};
use std::fmt;
use std::time::{SystemTime, UNIX_EPOCH};

use nzbvfs_arr::{
    ArrError, Instance, RadarrApi, RadarrV3, Side, SonarrApi, Written, mirror_series_body,
};
use nzbvfs_catalog::{Catalog, CatalogError, ExternalSource, MirrorArr};
use serde_json::Value;

use crate::config::{SyncConfig, SyncSettings};
use crate::copy::copy_clients;

/// One disk title to create on the nzb arr, monitored and without a search.
#[derive(Debug, Clone, PartialEq)]
pub struct ToAdd {
    pub title: String,
    pub tvdb_id: i64,
    pub tmdb_id: i64,
    /// The nzb quality profile id whose name matches the disk profile's name.
    pub profile_id: i64,
    pub root_folder: String,
}

/// A disk title the nzb arr already holds, matched by tvdbId or tmdbId.
#[derive(Debug, Clone, PartialEq)]
pub struct AlreadyPresent {
    pub title: String,
    pub tvdb_id: i64,
    pub tmdb_id: i64,
}

/// Why a disk title cannot be imported yet.
#[derive(Debug, Clone, PartialEq)]
pub enum BlockReason {
    /// The disk profile has no nzb profile of the same name (trimmed,
    /// case-insensitive). Nothing is guessed.
    NoNzbProfile { disk_profile: String },
    /// The title points at a disk profile id the disk instance does not list.
    UnknownDiskProfile { disk_profile_id: i64 },
    /// Neither tvdbId nor tmdbId is set, so the title cannot be matched or added.
    NoId,
}

/// A disk title held back, with the reason.
#[derive(Debug, Clone, PartialEq)]
pub struct Blocked {
    pub title: String,
    pub tvdb_id: i64,
    pub tmdb_id: i64,
    pub reason: BlockReason,
}

/// The result of one plan. Each disk title lands in exactly one bucket, and
/// each bucket keeps the disk input order.
#[derive(Debug, Clone, PartialEq, Default)]
pub struct ImportPlan {
    pub to_add: Vec<ToAdd>,
    pub already_present: Vec<AlreadyPresent>,
    pub blocked: Vec<Blocked>,
}

/// Plan the import of disk series or movies onto the nzb instance.
///
/// `disk` and `nzb` are arr series or movie records (both use `title`,
/// `tvdbId` and `tmdbId`). `disk` titles carry `qualityProfileId`; the two
/// profile slices carry `id` and `name`. `nzb_root_folder` is copied onto each
/// [`ToAdd`].
///
/// Matching: a disk title is present on nzb when its tvdbId equals an nzb
/// tvdbId, or its tmdbId equals an nzb tmdbId. Zero ids never match. Profile
/// names match after trimming and lowercasing, as `copy.rs` does. When two nzb
/// profiles share a name, the first one listed wins.
pub fn plan_import(
    disk: &[Value],
    nzb: &[Value],
    disk_profiles: &[Value],
    nzb_profiles: &[Value],
    nzb_root_folder: &str,
) -> ImportPlan {
    let nzb_tvdb: HashSet<i64> = nzb
        .iter()
        .map(|v| int(v, "tvdbId"))
        .filter(|&i| i != 0)
        .collect();
    let nzb_tmdb: HashSet<i64> = nzb
        .iter()
        .map(|v| int(v, "tmdbId"))
        .filter(|&i| i != 0)
        .collect();

    let disk_names: HashMap<i64, String> = disk_profiles
        .iter()
        .filter_map(|p| Some((p.get("id")?.as_i64()?, str_field(p, "name"))))
        .collect();

    let mut nzb_by_name: HashMap<String, i64> = HashMap::new();
    for p in nzb_profiles {
        if let Some(id) = p.get("id").and_then(Value::as_i64) {
            nzb_by_name.entry(norm(&str_field(p, "name"))).or_insert(id);
        }
    }

    let mut plan = ImportPlan::default();
    for d in disk {
        let title = str_field(d, "title");
        let tvdb_id = int(d, "tvdbId");
        let tmdb_id = int(d, "tmdbId");

        if tvdb_id == 0 && tmdb_id == 0 {
            plan.blocked.push(Blocked {
                title,
                tvdb_id,
                tmdb_id,
                reason: BlockReason::NoId,
            });
            continue;
        }

        let present = (tvdb_id != 0 && nzb_tvdb.contains(&tvdb_id))
            || (tmdb_id != 0 && nzb_tmdb.contains(&tmdb_id));
        if present {
            plan.already_present.push(AlreadyPresent {
                title,
                tvdb_id,
                tmdb_id,
            });
            continue;
        }

        let disk_profile_id = int(d, "qualityProfileId");
        let Some(disk_profile) = disk_names.get(&disk_profile_id) else {
            plan.blocked.push(Blocked {
                title,
                tvdb_id,
                tmdb_id,
                reason: BlockReason::UnknownDiskProfile { disk_profile_id },
            });
            continue;
        };

        match nzb_by_name.get(&norm(disk_profile)) {
            Some(&profile_id) => plan.to_add.push(ToAdd {
                title,
                tvdb_id,
                tmdb_id,
                profile_id,
                root_folder: nzb_root_folder.to_string(),
            }),
            None => plan.blocked.push(Blocked {
                title,
                tvdb_id,
                tmdb_id,
                reason: BlockReason::NoNzbProfile {
                    disk_profile: disk_profile.clone(),
                },
            }),
        }
    }
    plan
}

/// Which arr a kind of title is mirrored onto. The mirror set is keyed by the
/// arr's own external id: tvdb for series, tmdb for movies.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MirrorKind {
    Series,
    Movie,
}

impl MirrorKind {
    fn arr(self) -> MirrorArr {
        match self {
            MirrorKind::Series => MirrorArr::Sonarr,
            MirrorKind::Movie => MirrorArr::Radarr,
        }
    }

    fn source(self) -> ExternalSource {
        match self {
            MirrorKind::Series => ExternalSource::Tvdb,
            MirrorKind::Movie => ExternalSource::Tmdb,
        }
    }

    /// The record field that carries the external id.
    fn id_field(self) -> &'static str {
        match self {
            MirrorKind::Series => "tvdbId",
            MirrorKind::Movie => "tmdbId",
        }
    }

    /// The external id of a title for this kind, or `None` when it is zero or
    /// does not fit the mirror set's `u32` column.
    fn external_id(self, tvdb_id: i64, tmdb_id: i64) -> Option<u32> {
        let id = match self {
            MirrorKind::Series => tvdb_id,
            MirrorKind::Movie => tmdb_id,
        };
        u32::try_from(id).ok().filter(|&i| i != 0)
    }
}

/// Dry-run plans and returns. Apply also adds on nzb and records the mirror set.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ImportMode {
    DryRun,
    Apply,
}

/// Which titles a run may add to the mirror set (WI-4953, B4).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ImportScope {
    /// The operator's import. Adds every disk title the planner places, and
    /// records the already-present ones. An apply run sets the follow-new
    /// baseline on first use.
    Manual,
    /// The per-cycle follow-new step. Adds only disk titles that were not on
    /// disk when the baseline was set, and never records an already-present
    /// series. Does nothing until a manual apply has set the baseline.
    FollowNew,
}

impl fmt::Display for BlockReason {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            BlockReason::NoNzbProfile { disk_profile } => {
                write!(f, "no nzb quality profile named {disk_profile}")
            }
            BlockReason::UnknownDiskProfile { disk_profile_id } => {
                write!(
                    f,
                    "disk profile {disk_profile_id} is not listed by the disk"
                )
            }
            BlockReason::NoId => write!(f, "neither a tvdb nor a tmdb id is set"),
        }
    }
}

/// Titles removed from the mirror set stay out: the import never adds or
/// records one again.
fn tombstoned(catalog: &Catalog, kind: MirrorKind, external_id: u32) -> Result<bool, ImportError> {
    Ok(catalog.is_tombstoned(kind.arr(), external_id)?)
}

fn now_secs() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_secs() as i64)
}

/// One title recorded in the mirror set by a run.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Recorded {
    pub title: String,
    pub external_id: u32,
    pub nzb_arr_id: u32,
}

/// What one run did. A dry-run has an empty `added` and `mirrored_existing`.
#[derive(Debug, Clone, PartialEq, Default)]
pub struct ImportReport {
    pub plan: ImportPlan,
    /// Titles this run created on nzb, in the order they were added.
    pub added: Vec<Recorded>,
    /// Titles nzb already held that this run newly put in the mirror set.
    pub mirrored_existing: Vec<Recorded>,
}

/// Why an import run did not finish.
#[derive(Debug)]
pub enum ImportError {
    /// The sync master flag is off. Nothing was built, read or written.
    SyncOff,
    /// No nzb library root folder is configured, so nothing can be added.
    NoRootFolder,
    /// No nzb movie root folder is configured, so no movie can be added (WI-4954).
    NoMovieRootFolder,
    /// The disk or nzb Radarr instance is not configured, so no movie import
    /// can run (WI-4954).
    NoRadarr,
    /// An arr call failed. The run stopped here; titles recorded so far stay.
    Arr(ArrError),
    /// The mirror set refused a row.
    Catalog(CatalogError),
    /// The data does not line up: a planned title is missing from its arr
    /// list, has no usable id, or nzb skipped a write it should have applied.
    Mismatch(String),
}

impl fmt::Display for ImportError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            ImportError::SyncOff => write!(f, "sync is off; nothing imported"),
            ImportError::NoRootFolder => {
                write!(f, "no nzb library root folder is set; nothing imported")
            }
            ImportError::NoMovieRootFolder => {
                write!(f, "no nzb movie root folder is set; nothing imported")
            }
            ImportError::NoRadarr => {
                write!(
                    f,
                    "the disk or nzb Radarr is not configured; nothing imported"
                )
            }
            ImportError::Arr(e) => write!(f, "import stopped by an arr error: {e}"),
            ImportError::Catalog(e) => write!(f, "mirror set: {e}"),
            ImportError::Mismatch(m) => write!(f, "import data mismatch: {m}"),
        }
    }
}

impl std::error::Error for ImportError {}

impl From<ArrError> for ImportError {
    fn from(e: ArrError) -> Self {
        ImportError::Arr(e)
    }
}

impl From<CatalogError> for ImportError {
    fn from(e: CatalogError) -> Self {
        ImportError::Catalog(e)
    }
}

/// Creates one planned title on nzb: monitored, no search. The disk record is
/// the source of the body. Returns the arr's reply, which carries the new id.
pub trait ImportWrite {
    fn add(
        &self,
        kind: MirrorKind,
        disk: &Value,
        to_add: &ToAdd,
    ) -> Result<Written<Value>, ArrError>;
}

/// Adds a series on nzb with [`mirror_series_body`] and `POST /series`.
pub struct SonarrWriter<'a, A: SonarrApi>(pub &'a A);

impl<A: SonarrApi> ImportWrite for SonarrWriter<'_, A> {
    fn add(
        &self,
        _kind: MirrorKind,
        disk: &Value,
        to_add: &ToAdd,
    ) -> Result<Written<Value>, ArrError> {
        let body = mirror_series_body(disk, to_add.profile_id, &to_add.root_folder)?;
        self.0.add_series_mirrored(&body)
    }
}

/// Adds a movie on nzb with `POST /api/v3/movie`, monitored and without a
/// search (the add-movie call of WI-4938).
pub struct RadarrWriter<'a, R: RadarrApi>(pub &'a R);

impl<R: RadarrApi> ImportWrite for RadarrWriter<'_, R> {
    fn add(
        &self,
        _kind: MirrorKind,
        disk: &Value,
        to_add: &ToAdd,
    ) -> Result<Written<Value>, ArrError> {
        self.0
            .add_movie(disk, to_add.profile_id, &to_add.root_folder)
    }
}

/// Run one import over lists the caller has already read. Plans first, then in
/// apply mode adds and records each `to_add` title before the next, and records
/// each already-present title that is not yet in the mirror set. Stops at the
/// first error, which the caller gets back. Records made before it stay.
#[allow(clippy::too_many_arguments)] // mirrors plan_import's inputs plus the run's
pub fn run_import(
    kind: MirrorKind,
    disk: &[Value],
    nzb: &[Value],
    disk_profiles: &[Value],
    nzb_profiles: &[Value],
    nzb_root: &str,
    mode: ImportMode,
    scope: ImportScope,
    catalog: &Catalog,
    writer: &impl ImportWrite,
) -> Result<ImportReport, ImportError> {
    let plan = plan_import(disk, nzb, disk_profiles, nzb_profiles, nzb_root);
    if mode == ImportMode::DryRun {
        return Ok(ImportReport {
            plan,
            ..ImportReport::default()
        });
    }

    let id_field = kind.id_field();
    // The titles on disk before this run's first add. Follow-new adds only
    // titles outside this set; a manual apply sets it once, on first use.
    let baseline = match scope {
        ImportScope::Manual => {
            let disk_ids: Vec<u32> = disk
                .iter()
                .filter_map(|d| kind.external_id(int(d, "tvdbId"), int(d, "tmdbId")))
                .collect();
            catalog.establish_import_baseline(kind.arr(), &disk_ids, now_secs())?;
            None
        }
        ImportScope::FollowNew => match catalog.import_baseline_ids(kind.arr())? {
            Some(ids) => Some(ids),
            // No manual import has run yet, so there is no baseline to follow.
            None => {
                return Ok(ImportReport {
                    plan,
                    ..ImportReport::default()
                });
            }
        },
    };

    let mut added = Vec::new();
    for item in &plan.to_add {
        let external_id = kind
            .external_id(item.tvdb_id, item.tmdb_id)
            .ok_or_else(|| ImportError::Mismatch(format!("{}: no usable id", item.title)))?;
        if tombstoned(catalog, kind, external_id)? {
            continue;
        }
        if baseline
            .as_ref()
            .is_some_and(|ids| ids.contains(&external_id))
        {
            continue;
        }
        let disk_record = find_by_id(disk, id_field, i64::from(external_id)).ok_or_else(|| {
            ImportError::Mismatch(format!("{}: not in the disk list", item.title))
        })?;

        let created = match writer.add(kind, disk_record, item)? {
            Written::Applied(v) => v,
            Written::Skipped => {
                return Err(ImportError::Mismatch(format!(
                    "{}: nzb skipped the add",
                    item.title
                )));
            }
        };
        let nzb_arr_id = record_id(&created, &item.title)?;
        // Record before the next title is added, so a failure after this point
        // leaves the title in the mirror set.
        kind.record(catalog, external_id, nzb_arr_id)?;
        added.push(Recorded {
            title: item.title.clone(),
            external_id,
            nzb_arr_id,
        });
    }

    // Follow-new never sweeps an existing series into the mirror set: that
    // would end the one-owner rule for it (WI-4953).
    let present_titles: &[AlreadyPresent] = match scope {
        ImportScope::Manual => &plan.already_present,
        ImportScope::FollowNew => &[],
    };
    let mut mirrored_existing = Vec::new();
    for present in present_titles {
        let Some(external_id) = kind.external_id(present.tvdb_id, present.tmdb_id) else {
            // Matched only by the other id, which this kind cannot mirror.
            continue;
        };
        if tombstoned(catalog, kind, external_id)? {
            continue;
        }
        let Some(nzb_record) = find_by_id(nzb, id_field, i64::from(external_id)) else {
            continue;
        };
        let nzb_arr_id = record_id(nzb_record, &present.title)?;
        if kind.record(catalog, external_id, nzb_arr_id)? {
            mirrored_existing.push(Recorded {
                title: present.title.clone(),
                external_id,
                nzb_arr_id,
            });
        }
    }

    Ok(ImportReport {
        plan,
        added,
        mirrored_existing,
    })
}

impl MirrorKind {
    /// Put one title in the mirror set. True when a row was added.
    fn record(
        self,
        catalog: &Catalog,
        external_id: u32,
        nzb_arr_id: u32,
    ) -> Result<bool, ImportError> {
        Ok(catalog.add_mirror_item(
            self.arr(),
            self.source(),
            external_id,
            nzb_arr_id,
            now_secs(),
        )?)
    }
}

fn find_by_id<'a>(records: &'a [Value], field: &str, id: i64) -> Option<&'a Value> {
    records.iter().find(|r| int(r, field) == id)
}

fn record_id(record: &Value, title: &str) -> Result<u32, ImportError> {
    record
        .get("id")
        .and_then(Value::as_i64)
        .and_then(|i| u32::try_from(i).ok())
        .filter(|&i| i != 0)
        .ok_or_else(|| ImportError::Mismatch(format!("{title}: the arr reply has no id")))
}

/// Run one series import on request (WI-4943, I3a), as `copy::request_copy`
/// does for settings. Reads the disk and nzb series and quality profiles, plans
/// with [`plan_import`], and in apply mode adds each missing series on nzb and
/// records it in `catalog`. Call `Catalog::enable_sync_schema` first.
///
/// Returns [`ImportError::SyncOff`] without building or contacting either arr
/// when the sync flag is off. Disk is only read: the disk client's gate is closed.
pub fn request_import_series(
    config: &SyncConfig,
    catalog: &Catalog,
    mode: ImportMode,
) -> Result<ImportReport, ImportError> {
    request_series(config, catalog, mode, ImportScope::Manual)
}

/// The follow-new step (WI-4953, B4): adds only series that appeared on disk
/// after the import's baseline, and never records an already-present series.
/// Apply only. Returns an empty report until a manual apply has set the
/// baseline. The per-cycle caller runs it with the sync flag on.
pub fn request_follow_new(
    config: &SyncConfig,
    catalog: &Catalog,
) -> Result<ImportReport, ImportError> {
    request_series(config, catalog, ImportMode::Apply, ImportScope::FollowNew)
}

fn request_series(
    config: &SyncConfig,
    catalog: &Catalog,
    mode: ImportMode,
    scope: ImportScope,
) -> Result<ImportReport, ImportError> {
    let SyncConfig::On(settings) = config else {
        return Err(ImportError::SyncOff);
    };
    let nzb_root = settings
        .nzb_root_folder
        .as_deref()
        .ok_or(ImportError::NoRootFolder)?;
    let (disk, nzb) = copy_clients(settings);

    let disk_series = disk.list_series()?;
    let disk_profiles = disk.list_quality_profiles()?;
    let nzb_series = nzb.list_series()?;
    let nzb_profiles = nzb.list_quality_profiles()?;

    run_import(
        MirrorKind::Series,
        &disk_series,
        &nzb_series,
        &disk_profiles,
        &nzb_profiles,
        nzb_root,
        mode,
        scope,
        catalog,
        &SonarrWriter(&nzb),
    )
}

/// Run one movie import on request (WI-4954), the Radarr counterpart of
/// [`request_import_series`]. Reads the disk and nzb movies and quality
/// profiles, plans with [`plan_import`], and in apply mode adds each missing
/// movie on nzb through [`RadarrWriter`], recording it in `catalog` before the
/// next. The tombstone and baseline rules of [`run_import`] apply unchanged.
/// Call `Catalog::enable_sync_schema` first.
///
/// Returns [`ImportError::SyncOff`] without building or contacting either arr
/// when the sync flag is off. Disk is only read: the disk client's gate is closed.
pub fn request_import_movies(
    config: &SyncConfig,
    catalog: &Catalog,
    mode: ImportMode,
) -> Result<ImportReport, ImportError> {
    let SyncConfig::On(settings) = config else {
        return Err(ImportError::SyncOff);
    };
    let (disk, nzb, nzb_root) = movie_clients(settings)?;

    let disk_movies = RadarrApi::list_movies(&disk)?;
    let disk_profiles = disk.quality_profiles()?;
    let nzb_movies = RadarrApi::list_movies(&nzb)?;
    let nzb_profiles = nzb.quality_profiles()?;

    run_import(
        MirrorKind::Movie,
        &disk_movies,
        &nzb_movies,
        &disk_profiles,
        &nzb_profiles,
        &nzb_root,
        mode,
        ImportScope::Manual,
        catalog,
        &RadarrWriter(&nzb),
    )
}

/// The disk and nzb Radarr clients, and the nzb movie root folder. Built like
/// the series clients: the disk client has its write gate closed.
fn movie_clients(settings: &SyncSettings) -> Result<(RadarrV3, RadarrV3, String), ImportError> {
    let root = settings
        .nzb_movie_root_folder
        .clone()
        .ok_or(ImportError::NoMovieRootFolder)?;
    let (Some(disk), Some(nzb)) = (&settings.radarr_disk, &settings.radarr_nzb) else {
        return Err(ImportError::NoRadarr);
    };
    Ok((
        RadarrV3::new(Instance::new(
            "radarr-disk",
            &disk.base_url,
            &disk.api_key,
            Side::Disk,
        )),
        RadarrV3::new(Instance::new(
            "radarr-nzb",
            &nzb.base_url,
            &nzb.api_key,
            Side::Nzb,
        )),
        root,
    ))
}

/// The daily-cap search for one arr, run by the sync cycle (WI-4955, B1). It
/// searches the oldest pending mirror titles on nzb, up to the day's cap from
/// the settings, counted against the UTC day of `now`. `mode` is the ladder's:
/// dry-run plans and logs only. With the sync flag off this returns
/// [`ImportError::SyncOff`] and builds nothing. A Radarr search needs the nzb
/// Radarr, else [`ImportError::NoRadarr`].
pub fn request_mirror_search(
    config: &SyncConfig,
    catalog: &Catalog,
    kind: MirrorKind,
    mode: ImportMode,
    now: i64,
) -> Result<SearchReport, ImportError> {
    let SyncConfig::On(settings) = config else {
        return Err(ImportError::SyncOff);
    };
    match kind {
        MirrorKind::Series => {
            let (_, nzb) = copy_clients(settings);
            run_search_cycle(
                kind,
                settings.import_search_cap_sonarr,
                mode,
                catalog,
                &SonarrWriter(&nzb),
                now,
            )
        }
        MirrorKind::Movie => {
            let Some(radarr) = &settings.radarr_nzb else {
                return Err(ImportError::NoRadarr);
            };
            let nzb = RadarrV3::new(Instance::new(
                "radarr-nzb",
                &radarr.base_url,
                &radarr.api_key,
                Side::Nzb,
            ));
            run_search_cycle(
                kind,
                settings.import_search_cap_radarr,
                mode,
                catalog,
                &RadarrWriter(&nzb),
                now,
            )
        }
    }
}

/// Searches one mirror title on nzb (WI-4944, I3b). Sonarr runs `SeriesSearch`
/// and Radarr `MoviesSearch`, one command per title.
pub trait ImportSearch {
    fn search(&self, nzb_arr_id: i64) -> Result<Written<Value>, ArrError>;
}

impl<A: SonarrApi> ImportSearch for SonarrWriter<'_, A> {
    fn search(&self, nzb_arr_id: i64) -> Result<Written<Value>, ArrError> {
        self.0.search_series(nzb_arr_id)
    }
}

impl<R: RadarrApi> ImportSearch for RadarrWriter<'_, R> {
    fn search(&self, nzb_arr_id: i64) -> Result<Written<Value>, ArrError> {
        self.0.search_movies(&[nzb_arr_id])
    }
}

/// One mirror title a search cycle searched, or would search in dry-run.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SearchedTitle {
    pub external_id: u32,
    pub nzb_arr_id: u32,
}

/// What one search cycle did for one arr.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct SearchReport {
    /// Searches left under the day's cap when the cycle started.
    pub room: u32,
    /// Titles searched on nzb this cycle, oldest first. Empty in dry-run.
    pub searched: Vec<SearchedTitle>,
    /// Titles a dry-run cycle would search. Empty in apply mode.
    pub planned: Vec<SearchedTitle>,
}

/// Run one search cycle for `kind` (WI-4944, I3b; design §3 step 3). Searches
/// the oldest pending mirror titles, up to the day's remaining `cap` for this
/// arr. The count is read from the catalogue, so the cap holds across cycles
/// and restarts, and it resets with the UTC day of `now`. Each title is marked
/// searched after its search succeeds. Dry-run plans and logs only, and sends
/// nothing. A failed search stops the cycle and the title stays pending for
/// the next one.
pub fn run_search_cycle(
    kind: MirrorKind,
    cap: u32,
    mode: ImportMode,
    catalog: &Catalog,
    writer: &impl ImportSearch,
    now: i64,
) -> Result<SearchReport, ImportError> {
    let arr = kind.arr();
    let used = catalog.mirror_searches_today(arr, now)?;
    let room = cap.saturating_sub(used);
    let mut report = SearchReport {
        room,
        ..SearchReport::default()
    };
    if room == 0 {
        return Ok(report);
    }

    for item in catalog.pending_mirror_items(arr, room)? {
        let title = SearchedTitle {
            external_id: item.external_id,
            nzb_arr_id: item.nzb_arr_id,
        };
        if mode == ImportMode::DryRun {
            log::info!(
                "dry-run mirror search would search arr={} external_id={} nzb_arr_id={}",
                arr.as_str(),
                title.external_id,
                title.nzb_arr_id
            );
            report.planned.push(title);
            continue;
        }

        match writer.search(i64::from(title.nzb_arr_id))? {
            Written::Applied(_) => {}
            Written::Skipped => {
                return Err(ImportError::Mismatch(format!(
                    "arr={} external_id={}: nzb skipped the search",
                    arr.as_str(),
                    title.external_id
                )));
            }
        }
        if !catalog.mark_mirror_searched(arr, title.external_id, now)? {
            return Err(ImportError::Mismatch(format!(
                "arr={} external_id={}: not pending when marked searched",
                arr.as_str(),
                title.external_id
            )));
        }
        report.searched.push(title);
    }
    Ok(report)
}

/// Match key for profile names: trimmed and lowercased, as `copy.rs` does.
fn norm(name: &str) -> String {
    name.trim().to_lowercase()
}

fn int(v: &Value, field: &str) -> i64 {
    v.get(field).and_then(Value::as_i64).unwrap_or(0)
}

fn str_field(v: &Value, field: &str) -> String {
    v.get(field)
        .and_then(Value::as_str)
        .unwrap_or_default()
        .to_string()
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    /// What a single disk title should come out as.
    #[derive(Debug)]
    enum Expect {
        Add { profile_id: i64 },
        Present,
        Blocked(BlockReason),
    }

    fn profiles() -> (Vec<Value>, Vec<Value>) {
        let disk = vec![
            json!({"id": 1, "name": "HD-1080p"}),
            json!({"id": 2, "name": "Any"}),
            json!({"id": 3, "name": "Ultra-HD"}),
        ];
        let nzb = vec![
            json!({"id": 10, "name": "  hd-1080P "}),
            json!({"id": 11, "name": "Any"}),
            json!({"id": 12, "name": "Other"}),
            json!({"id": 13, "name": "any"}),
        ];
        (disk, nzb)
    }

    #[test]
    fn table_one_title_per_outcome() {
        let (disk_profiles, nzb_profiles) = profiles();
        let cases: Vec<(&str, Value, Vec<Value>, Expect)> = vec![
            (
                "missing on nzb, profile matches by trimmed case-insensitive name",
                json!({"title": "A", "tvdbId": 100, "tmdbId": 0, "qualityProfileId": 1}),
                vec![],
                Expect::Add { profile_id: 10 },
            ),
            (
                "present by tvdbId",
                json!({"title": "B", "tvdbId": 200, "tmdbId": 0, "qualityProfileId": 2}),
                vec![json!({"title": "B", "tvdbId": 200, "tmdbId": 0})],
                Expect::Present,
            ),
            (
                "present by tmdbId when tvdbId differs",
                json!({"title": "C", "tvdbId": 300, "tmdbId": 9, "qualityProfileId": 2}),
                vec![json!({"title": "C", "tvdbId": 0, "tmdbId": 9})],
                Expect::Present,
            ),
            (
                "blocked: disk profile has no nzb profile of that name",
                json!({"title": "D", "tvdbId": 400, "tmdbId": 0, "qualityProfileId": 3}),
                vec![],
                Expect::Blocked(BlockReason::NoNzbProfile {
                    disk_profile: "Ultra-HD".into(),
                }),
            ),
            (
                "blocked: disk profile id is not listed on disk",
                json!({"title": "E", "tvdbId": 500, "tmdbId": 0, "qualityProfileId": 99}),
                vec![],
                Expect::Blocked(BlockReason::UnknownDiskProfile {
                    disk_profile_id: 99,
                }),
            ),
            (
                "blocked: no tvdbId and no tmdbId",
                json!({"title": "F", "tvdbId": 0, "tmdbId": 0, "qualityProfileId": 1}),
                vec![],
                Expect::Blocked(BlockReason::NoId),
            ),
        ];

        for (label, disk_title, nzb_items, expect) in cases {
            let plan = plan_import(
                &[disk_title],
                &nzb_items,
                &disk_profiles,
                &nzb_profiles,
                "/lib",
            );
            let placed = plan.to_add.len() + plan.already_present.len() + plan.blocked.len();
            assert_eq!(placed, 1, "{label}: one bucket per title");
            match expect {
                Expect::Add { profile_id } => {
                    assert_eq!(plan.to_add.len(), 1, "{label}");
                    assert_eq!(plan.to_add[0].profile_id, profile_id, "{label}");
                    assert_eq!(plan.to_add[0].root_folder, "/lib", "{label}");
                }
                Expect::Present => assert_eq!(plan.already_present.len(), 1, "{label}"),
                Expect::Blocked(reason) => {
                    assert_eq!(plan.blocked.len(), 1, "{label}");
                    assert_eq!(plan.blocked[0].reason, reason, "{label}");
                }
            }
        }
    }

    #[test]
    fn duplicate_nzb_profile_names_take_the_first() {
        let (disk_profiles, nzb_profiles) = profiles();
        // Disk "Any" (id 2) matches nzb id 11 first, not the later "any" (id 13).
        let disk = [json!({"title": "G", "tvdbId": 600, "qualityProfileId": 2})];
        let plan = plan_import(&disk, &[], &disk_profiles, &nzb_profiles, "/lib");
        assert_eq!(plan.to_add[0].profile_id, 11);
    }

    #[test]
    fn buckets_keep_input_order_and_cover_every_title() {
        let (disk_profiles, nzb_profiles) = profiles();
        let disk = [
            json!({"title": "one", "tvdbId": 1, "qualityProfileId": 1}),
            json!({"title": "two", "tvdbId": 2, "qualityProfileId": 3}),
            json!({"title": "three", "tvdbId": 3, "qualityProfileId": 2}),
            json!({"title": "four", "tvdbId": 4, "qualityProfileId": 1}),
        ];
        let nzb = [json!({"title": "four", "tvdbId": 4})];
        let plan = plan_import(&disk, &nzb, &disk_profiles, &nzb_profiles, "/lib");

        let added: Vec<&str> = plan.to_add.iter().map(|a| a.title.as_str()).collect();
        assert_eq!(added, ["one", "three"]);
        assert_eq!(plan.blocked.len(), 1);
        assert_eq!(plan.blocked[0].title, "two");
        assert_eq!(plan.already_present.len(), 1);
        assert_eq!(plan.already_present[0].title, "four");
        assert_eq!(
            plan.to_add.len() + plan.blocked.len() + plan.already_present.len(),
            disk.len()
        );
    }

    #[test]
    fn empty_disk_yields_empty_plan() {
        let (disk_profiles, nzb_profiles) = profiles();
        assert_eq!(
            plan_import(&[], &[], &disk_profiles, &nzb_profiles, "/lib"),
            ImportPlan::default()
        );
    }
}

#[cfg(test)]
mod executor_tests {
    use std::cell::RefCell;

    use serde_json::json;

    use super::*;

    /// A fake nzb write API. Each add stores the created record in `store`,
    /// so a rerun can plan against what the fake holds. Before each add it
    /// checks that every earlier stored title is already in the mirror set.
    /// The call numbered `fail_on` (0-based) fails instead.
    struct FakeWriter<'a> {
        catalog: &'a Catalog,
        store: RefCell<Vec<Value>>,
        calls: RefCell<Vec<String>>,
        fail_on: Option<usize>,
    }

    impl<'a> FakeWriter<'a> {
        fn new(catalog: &'a Catalog, fail_on: Option<usize>) -> Self {
            Self {
                catalog,
                store: RefCell::new(Vec::new()),
                calls: RefCell::new(Vec::new()),
                fail_on,
            }
        }
    }

    impl ImportWrite for FakeWriter<'_> {
        fn add(
            &self,
            kind: MirrorKind,
            disk: &Value,
            to_add: &ToAdd,
        ) -> Result<Written<Value>, ArrError> {
            let n = self.calls.borrow().len();
            for earlier in self.store.borrow().iter() {
                let ext = int(earlier, kind.id_field());
                let recorded = self
                    .catalog
                    .is_mirrored(kind.arr(), ext as u32)
                    .expect("catalog read");
                assert!(
                    recorded,
                    "earlier title {ext} must be recorded before add {n}"
                );
            }
            self.calls.borrow_mut().push(to_add.title.clone());
            if self.fail_on == Some(n) {
                return Err(ArrError::Transport("fake failure".into()));
            }
            let mut rec = disk.clone();
            rec.as_object_mut()
                .expect("object")
                .insert("id".into(), json!(1000 + n as i64));
            self.store.borrow_mut().push(rec.clone());
            Ok(Written::Applied(rec))
        }
    }

    fn series(title: &str, tvdb: i64) -> Value {
        json!({
            "title": title,
            "tvdbId": tvdb,
            "tmdbId": 0,
            "qualityProfileId": 1,
            "seasons": [{"seasonNumber": 1, "monitored": true}],
        })
    }

    fn profiles() -> (Vec<Value>, Vec<Value>) {
        (
            vec![json!({"id": 1, "name": "HD-1080p"})],
            vec![json!({"id": 10, "name": "HD-1080p"})],
        )
    }

    fn disk_three() -> Vec<Value> {
        vec![
            series("Alpha", 100),
            series("Beta", 200),
            series("Gamma", 300),
        ]
    }

    fn catalog() -> Catalog {
        let c = Catalog::open_in_memory().expect("open");
        c.enable_sync_schema().expect("schema");
        c
    }

    fn run(
        kind: MirrorKind,
        disk: &[Value],
        nzb: &[Value],
        mode: ImportMode,
        catalog: &Catalog,
        writer: &FakeWriter<'_>,
    ) -> Result<ImportReport, ImportError> {
        let (dp, np) = profiles();
        run_import(
            kind,
            disk,
            nzb,
            &dp,
            &np,
            "/lib",
            mode,
            ImportScope::Manual,
            catalog,
            writer,
        )
    }

    /// One follow-new step: apply, scope FollowNew.
    fn follow(
        disk: &[Value],
        nzb: &[Value],
        catalog: &Catalog,
        writer: &FakeWriter<'_>,
    ) -> Result<ImportReport, ImportError> {
        let (dp, np) = profiles();
        run_import(
            MirrorKind::Series,
            disk,
            nzb,
            &dp,
            &np,
            "/lib",
            ImportMode::Apply,
            ImportScope::FollowNew,
            catalog,
            writer,
        )
    }

    /// The nzb records a fake writer stored, minus the ones for `tvdb`.
    fn nzb_without(w: &FakeWriter<'_>, tvdb: i64) -> Vec<Value> {
        w.store
            .borrow()
            .iter()
            .filter(|r| int(r, "tvdbId") != tvdb)
            .cloned()
            .collect()
    }

    #[test]
    fn removed_title_stays_out_of_the_set_across_cycles() {
        let c = catalog();
        let w = FakeWriter::new(&c, None);
        run(
            MirrorKind::Series,
            &disk_three(),
            &[],
            ImportMode::Apply,
            &c,
            &w,
        )
        .expect("first import");
        assert!(c.remove_mirror_item(MirrorArr::Sonarr, 200).unwrap());
        assert!(c.is_tombstoned(MirrorArr::Sonarr, 200).unwrap());

        // A follow-new cycle with Beta still on nzb: Beta is not re-recorded,
        // so the one-owner rule applies to it again.
        let w2 = FakeWriter::new(&c, None);
        let nzb_now = w.store.borrow().clone();
        follow(&disk_three(), &nzb_now, &c, &w2).expect("follow-new cycle");
        assert!(w2.calls.borrow().is_empty(), "follow-new re-adds nothing");
        assert!(!c.is_mirrored(MirrorArr::Sonarr, 200).unwrap());

        // A manual rerun with Beta gone from nzb does not add it back either.
        let w3 = FakeWriter::new(&c, None);
        let nzb_gone = nzb_without(&w, 200);
        run(
            MirrorKind::Series,
            &disk_three(),
            &nzb_gone,
            ImportMode::Apply,
            &c,
            &w3,
        )
        .expect("manual rerun");
        assert!(!w3.calls.borrow().contains(&"Beta".to_string()));
        assert!(!c.is_mirrored(MirrorArr::Sonarr, 200).unwrap());
        assert!(
            c.is_mirrored(MirrorArr::Sonarr, 100).unwrap(),
            "others stay"
        );
    }

    #[test]
    fn follow_new_adds_only_titles_after_the_baseline() {
        let c = catalog();
        let w = FakeWriter::new(&c, None);
        // The manual import sets the baseline with Alpha on disk.
        run(
            MirrorKind::Series,
            &[series("Alpha", 100)],
            &[],
            ImportMode::Apply,
            &c,
            &w,
        )
        .expect("baseline import");

        // Beta is already on nzb (a shared series, not mirrored); Gamma is new.
        let disk = [
            series("Alpha", 100),
            series("Beta", 200),
            series("Gamma", 300),
        ];
        let mut nzb = nzb_without(&w, 0);
        nzb.push(json!({"id": 7, "title": "Beta", "tvdbId": 200, "tmdbId": 0}));
        let w2 = FakeWriter::new(&c, None);
        let report = follow(&disk, &nzb, &c, &w2).expect("follow-new");

        assert_eq!(
            *w2.calls.borrow(),
            ["Gamma"],
            "only the title after the baseline"
        );
        assert!(report.mirrored_existing.is_empty());
        assert!(
            !c.is_mirrored(MirrorArr::Sonarr, 200).unwrap(),
            "a pre-existing shared series is not swept in"
        );
        assert!(c.is_mirrored(MirrorArr::Sonarr, 300).unwrap());
    }

    #[test]
    fn follow_new_does_nothing_before_a_baseline() {
        let c = catalog();
        let w = FakeWriter::new(&c, None);
        let report = follow(&disk_three(), &[], &c, &w).expect("follow-new");
        assert!(w.calls.borrow().is_empty());
        assert!(report.added.is_empty());
        assert!(
            c.pending_mirror_items(MirrorArr::Sonarr, 10)
                .unwrap()
                .is_empty()
        );
    }

    #[test]
    fn title_follow_new_added_then_removed_is_not_re_added() {
        let c = catalog();
        let w = FakeWriter::new(&c, None);
        run(
            MirrorKind::Series,
            &[series("Alpha", 100)],
            &[],
            ImportMode::Apply,
            &c,
            &w,
        )
        .expect("baseline import");

        // Gamma appears after the baseline and follow-new adds it.
        let disk = [series("Alpha", 100), series("Gamma", 300)];
        let w2 = FakeWriter::new(&c, None);
        follow(&disk, &nzb_without(&w, 0), &c, &w2).expect("follow-new adds Gamma");
        assert_eq!(*w2.calls.borrow(), ["Gamma"]);
        assert!(c.remove_mirror_item(MirrorArr::Sonarr, 300).unwrap());

        // Gamma is gone from nzb too; the next cycle must not add it again.
        let w3 = FakeWriter::new(&c, None);
        follow(&disk, &nzb_without(&w, 0), &c, &w3).expect("next cycle");
        assert!(w3.calls.borrow().is_empty(), "tombstone holds");
        assert!(!c.is_mirrored(MirrorArr::Sonarr, 300).unwrap());
    }

    #[test]
    fn dry_run_plans_and_writes_nothing() {
        let c = catalog();
        let w = FakeWriter::new(&c, None);
        let report = run(
            MirrorKind::Series,
            &disk_three(),
            &[],
            ImportMode::DryRun,
            &c,
            &w,
        )
        .expect("dry run");
        assert_eq!(report.plan.to_add.len(), 3);
        assert!(report.added.is_empty());
        assert!(w.calls.borrow().is_empty());
        assert!(!c.is_mirrored(MirrorArr::Sonarr, 100).unwrap());
    }

    #[test]
    fn apply_adds_each_title_and_records_it_before_the_next() {
        let c = catalog();
        let w = FakeWriter::new(&c, None);
        let report = run(
            MirrorKind::Series,
            &disk_three(),
            &[],
            ImportMode::Apply,
            &c,
            &w,
        )
        .expect("apply");
        assert_eq!(*w.calls.borrow(), ["Alpha", "Beta", "Gamma"]);
        assert_eq!(report.added.len(), 3);
        assert_eq!(report.added[0].nzb_arr_id, 1000);
        for tvdb in [100, 200, 300] {
            assert!(c.is_mirrored(MirrorArr::Sonarr, tvdb).unwrap());
        }
    }

    #[test]
    fn rerun_after_success_adds_nothing() {
        let c = catalog();
        let w = FakeWriter::new(&c, None);
        run(
            MirrorKind::Series,
            &disk_three(),
            &[],
            ImportMode::Apply,
            &c,
            &w,
        )
        .expect("first");
        let nzb_now = w.store.borrow().clone();

        let w2 = FakeWriter::new(&c, None);
        let report = run(
            MirrorKind::Series,
            &disk_three(),
            &nzb_now,
            ImportMode::Apply,
            &c,
            &w2,
        )
        .expect("rerun");
        assert!(w2.calls.borrow().is_empty(), "no add on rerun");
        assert!(report.added.is_empty());
        assert!(
            report.mirrored_existing.is_empty(),
            "already recorded, nothing new"
        );
        assert_eq!(
            c.pending_mirror_items(MirrorArr::Sonarr, 100)
                .unwrap()
                .len(),
            3
        );
    }

    #[test]
    fn error_mid_way_stops_and_a_rerun_continues() {
        let c = catalog();
        let w = FakeWriter::new(&c, Some(1));
        let err = run(
            MirrorKind::Series,
            &disk_three(),
            &[],
            ImportMode::Apply,
            &c,
            &w,
        )
        .expect_err("second add fails");
        assert!(matches!(err, ImportError::Arr(_)));
        assert_eq!(*w.calls.borrow(), ["Alpha", "Beta"]);
        assert!(c.is_mirrored(MirrorArr::Sonarr, 100).unwrap());
        assert!(!c.is_mirrored(MirrorArr::Sonarr, 200).unwrap());
        assert!(!c.is_mirrored(MirrorArr::Sonarr, 300).unwrap());

        // The rerun sees Alpha on nzb (already recorded) and adds the rest.
        let nzb_now = w.store.borrow().clone();
        let w2 = FakeWriter::new(&c, None);
        let report = run(
            MirrorKind::Series,
            &disk_three(),
            &nzb_now,
            ImportMode::Apply,
            &c,
            &w2,
        )
        .expect("rerun");
        assert_eq!(*w2.calls.borrow(), ["Beta", "Gamma"]);
        assert_eq!(report.added.len(), 2);
        assert!(report.mirrored_existing.is_empty());
        assert_eq!(
            c.pending_mirror_items(MirrorArr::Sonarr, 100)
                .unwrap()
                .len(),
            3
        );
    }

    #[test]
    fn present_but_unmirrored_is_recorded_without_an_add() {
        let c = catalog();
        let w = FakeWriter::new(&c, None);
        let nzb = [json!({"id": 7, "title": "Alpha", "tvdbId": 100, "tmdbId": 0})];
        let disk = [series("Alpha", 100), series("Beta", 200)];
        let report =
            run(MirrorKind::Series, &disk, &nzb, ImportMode::Apply, &c, &w).expect("apply");
        assert_eq!(*w.calls.borrow(), ["Beta"]);
        assert_eq!(report.mirrored_existing.len(), 1);
        assert_eq!(report.mirrored_existing[0].nzb_arr_id, 7);
        assert!(c.is_mirrored(MirrorArr::Sonarr, 100).unwrap());
    }

    #[test]
    fn movies_are_recorded_under_radarr_by_tmdb_id() {
        let c = catalog();
        let w = FakeWriter::new(&c, None);
        let disk = [json!({"title": "Film", "tvdbId": 0, "tmdbId": 555, "qualityProfileId": 1})];
        run(MirrorKind::Movie, &disk, &[], ImportMode::Apply, &c, &w).expect("apply");
        assert!(c.is_mirrored(MirrorArr::Radarr, 555).unwrap());
        assert!(!c.is_mirrored(MirrorArr::Sonarr, 555).unwrap());
    }

    #[test]
    fn flag_off_returns_sync_off_before_any_call() {
        let c = catalog();
        let err =
            request_import_series(&SyncConfig::Off, &c, ImportMode::Apply).expect_err("flag off");
        assert!(matches!(err, ImportError::SyncOff));
        assert!(
            c.pending_mirror_items(MirrorArr::Sonarr, 10)
                .unwrap()
                .is_empty()
        );
    }
}

#[cfg(test)]
mod search_tests {
    use std::cell::RefCell;

    use serde_json::json;

    use super::*;
    use crate::time::parse_iso;

    /// Records each search; fails every call when `fail` is set.
    struct FakeSearch {
        calls: RefCell<Vec<i64>>,
        fail: bool,
    }

    impl FakeSearch {
        fn new(fail: bool) -> Self {
            Self {
                calls: RefCell::new(Vec::new()),
                fail,
            }
        }
    }

    impl ImportSearch for FakeSearch {
        fn search(&self, nzb_arr_id: i64) -> Result<Written<Value>, ArrError> {
            self.calls.borrow_mut().push(nzb_arr_id);
            if self.fail {
                return Err(ArrError::Transport("fake failure".into()));
            }
            Ok(Written::Applied(json!({"id": nzb_arr_id})))
        }
    }

    fn catalog() -> Catalog {
        let c = Catalog::open_in_memory().expect("open");
        c.enable_sync_schema().expect("schema");
        c
    }

    /// Five pending Sonarr titles, added in tvdb order, one minute apart.
    fn seed(c: &Catalog, base: i64) {
        for n in 1..=5u32 {
            c.add_mirror_item(
                MirrorArr::Sonarr,
                ExternalSource::Tvdb,
                100 + n,
                500 + n,
                base + i64::from(n) * 60,
            )
            .expect("add");
        }
    }

    fn day_9am() -> i64 {
        parse_iso("2026-11-29T09:00:00Z").expect("time")
    }

    fn run(c: &Catalog, cap: u32, mode: ImportMode, w: &FakeSearch, now: i64) -> SearchReport {
        run_search_cycle(MirrorKind::Series, cap, mode, c, w, now).expect("cycle")
    }

    #[test]
    fn cap_holds_across_cycles_in_one_day_and_resets_next_day() {
        let c = catalog();
        seed(&c, day_9am());
        let w = FakeSearch::new(false);

        let first = run(&c, 2, ImportMode::Apply, &w, day_9am());
        assert_eq!(first.room, 2);
        assert_eq!(first.searched.len(), 2);
        assert_eq!(*w.calls.borrow(), vec![501, 502], "oldest first");

        // Same day, later cycle: the cap is spent, so nothing is searched.
        let later = parse_iso("2026-11-29T17:00:00Z").expect("time");
        let second = run(&c, 2, ImportMode::Apply, &w, later);
        assert_eq!(second.room, 0);
        assert!(second.searched.is_empty());
        assert_eq!(w.calls.borrow().len(), 2);
        assert_eq!(
            c.mirror_searches_today(MirrorArr::Sonarr, later).unwrap(),
            2
        );

        // Next UTC day: the cap is back, and the next oldest titles go.
        let next = parse_iso("2026-11-30T00:30:00Z").expect("time");
        let third = run(&c, 2, ImportMode::Apply, &w, next);
        assert_eq!(third.room, 2);
        assert_eq!(*w.calls.borrow(), vec![501, 502, 503, 504]);
        assert_eq!(
            c.pending_mirror_items(MirrorArr::Sonarr, 10).unwrap().len(),
            1
        );
    }

    #[test]
    fn dry_run_plans_and_sends_nothing() {
        let c = catalog();
        seed(&c, day_9am());
        let w = FakeSearch::new(false);

        let report = run(&c, 25, ImportMode::DryRun, &w, day_9am());
        assert!(w.calls.borrow().is_empty(), "dry-run sends no search");
        assert!(report.searched.is_empty());
        assert_eq!(report.planned.len(), 5);
        assert_eq!(report.planned[0].nzb_arr_id, 501);
        assert_eq!(
            c.pending_mirror_items(MirrorArr::Sonarr, 10).unwrap().len(),
            5
        );
        assert_eq!(
            c.mirror_searches_today(MirrorArr::Sonarr, day_9am())
                .unwrap(),
            0
        );
    }

    #[test]
    fn failed_search_leaves_title_pending_and_uncounted() {
        let c = catalog();
        seed(&c, day_9am());
        let w = FakeSearch::new(true);

        let err = run_search_cycle(MirrorKind::Series, 25, ImportMode::Apply, &c, &w, day_9am())
            .expect_err("arr error");
        assert!(matches!(err, ImportError::Arr(_)));
        assert_eq!(
            c.pending_mirror_items(MirrorArr::Sonarr, 10).unwrap().len(),
            5
        );
        assert_eq!(
            c.mirror_searches_today(MirrorArr::Sonarr, day_9am())
                .unwrap(),
            0
        );
    }

    #[test]
    fn zero_cap_searches_nothing() {
        let c = catalog();
        seed(&c, day_9am());
        let w = FakeSearch::new(false);

        let report = run(&c, 0, ImportMode::Apply, &w, day_9am());
        assert_eq!(report.room, 0);
        assert!(w.calls.borrow().is_empty());
    }
}

#[cfg(test)]
mod movie_import_tests {
    use std::cell::RefCell;

    use serde_json::json;

    use super::*;

    /// A fake nzb Radarr. Adds are recorded as (profile id, root folder). Any
    /// search is counted, so a test can assert the import sent none.
    #[derive(Default)]
    struct FakeRadarr {
        adds: RefCell<Vec<(i64, String)>>,
        searches: RefCell<u32>,
    }

    impl RadarrApi for FakeRadarr {
        fn list_movies(&self) -> Result<Vec<Value>, ArrError> {
            Ok(Vec::new())
        }
        fn list_tags(&self) -> Result<Vec<Value>, ArrError> {
            Ok(Vec::new())
        }
        fn update_movie(&self, _movie: &Value) -> Result<Written<Value>, ArrError> {
            unreachable!("the import never updates a movie")
        }
        fn set_movie_monitored(
            &self,
            _movie: &Value,
            _monitored: bool,
        ) -> Result<Written<Value>, ArrError> {
            unreachable!("the import never changes monitoring")
        }
        fn delete_movie_file(&self, _file_id: i64) -> Result<Written<()>, ArrError> {
            unreachable!("the import never deletes a file")
        }
        fn search_movies(&self, _movie_ids: &[i64]) -> Result<Written<Value>, ArrError> {
            *self.searches.borrow_mut() += 1;
            Ok(Written::Skipped)
        }
        fn add_movie(
            &self,
            disk_movie: &Value,
            quality_profile_id: i64,
            root_folder_path: &str,
        ) -> Result<Written<Value>, ArrError> {
            let n = self.adds.borrow().len() as i64;
            self.adds
                .borrow_mut()
                .push((quality_profile_id, root_folder_path.to_string()));
            let mut created = disk_movie.clone();
            created
                .as_object_mut()
                .expect("object")
                .insert("id".into(), json!(900 + n));
            Ok(Written::Applied(created))
        }
    }

    fn movie(title: &str, tmdb: i64) -> Value {
        json!({
            "title": title,
            "tmdbId": tmdb,
            "tvdbId": 0,
            "qualityProfileId": 1,
            "monitored": true,
            "hasFile": true,
        })
    }

    fn profiles() -> (Vec<Value>, Vec<Value>) {
        (
            vec![json!({"id": 1, "name": "HD-1080p"})],
            vec![json!({"id": 10, "name": "HD-1080p"})],
        )
    }

    fn catalog() -> Catalog {
        let c = Catalog::open_in_memory().expect("open");
        c.enable_sync_schema().expect("schema");
        c
    }

    fn import(
        disk: &[Value],
        nzb: &[Value],
        catalog: &Catalog,
        nzb_radarr: &FakeRadarr,
    ) -> Result<ImportReport, ImportError> {
        let (dp, np) = profiles();
        run_import(
            MirrorKind::Movie,
            disk,
            nzb,
            &dp,
            &np,
            "/movies",
            ImportMode::Apply,
            ImportScope::Manual,
            catalog,
            &RadarrWriter(nzb_radarr),
        )
    }

    #[test]
    fn movie_import_adds_monitored_without_search_through_the_nzb_writer() {
        let c = catalog();
        let disk = [movie("Film A", 100), movie("Film B", 200)];
        let nzb = FakeRadarr::default();

        let report = import(&disk, &[], &c, &nzb).expect("import");

        assert_eq!(report.added.len(), 2);
        assert_eq!(
            *nzb.adds.borrow(),
            vec![(10, "/movies".to_string()), (10, "/movies".to_string())]
        );
        assert_eq!(*nzb.searches.borrow(), 0, "the add sends no search");
        assert!(c.is_mirrored(MirrorArr::Radarr, 100).unwrap());
        assert!(c.is_mirrored(MirrorArr::Radarr, 200).unwrap());
    }

    #[test]
    fn removed_movie_is_not_re_added_by_a_rerun() {
        let c = catalog();
        let disk = [movie("Film A", 100)];
        import(&disk, &[], &c, &FakeRadarr::default()).expect("first import");
        assert!(c.remove_mirror_item(MirrorArr::Radarr, 100).unwrap());
        assert!(c.is_tombstoned(MirrorArr::Radarr, 100).unwrap());

        // Film A is gone from nzb too; the rerun must not add it back.
        let again = FakeRadarr::default();
        import(&disk, &[], &c, &again).expect("rerun");
        assert!(again.adds.borrow().is_empty(), "tombstone holds");
        assert!(!c.is_mirrored(MirrorArr::Radarr, 100).unwrap());
    }

    #[test]
    fn movie_import_sets_the_baseline_for_radarr() {
        let c = catalog();
        import(&[movie("Film A", 100)], &[], &c, &FakeRadarr::default()).expect("import");
        let baseline = c
            .import_baseline_ids(MirrorArr::Radarr)
            .unwrap()
            .expect("baseline set");
        assert_eq!(baseline, HashSet::from([100]));
    }

    #[test]
    fn request_import_movies_with_sync_off_contacts_nothing() {
        let c = catalog();
        let err =
            request_import_movies(&SyncConfig::Off, &c, ImportMode::Apply).expect_err("flag off");
        assert!(matches!(err, ImportError::SyncOff));
        assert!(!c.import_baseline_ids(MirrorArr::Radarr).unwrap().is_some());
    }
}
