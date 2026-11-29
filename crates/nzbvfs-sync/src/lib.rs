//! Per-episode ownership planner and the dry-run sync task (WI-4538, S3).
//!
//! The planner is a port of the arr-sync sidecar's `ownership.py`. The task
//! reads both Sonarr instances with GETs only and logs what it would do. It
//! cannot write: it is built on [`ReadApi`], which has no write methods.

mod config;
mod copy;
mod diskswap;
mod health;
mod import;
mod metrics;
mod movies;
mod plan;
mod probe;
mod service;
mod swap;
mod syncer;
mod time;
mod view;

pub use config::{
    ConfigError, InstanceSettings, Ladder, SyncConfig, SyncSettings, WRITES_IMPLEMENTED,
};
pub use copy::{CopyRequestError, copy_clients, request_copy};
pub use diskswap::{
    DIR_FAIL_BACK, DIR_TO_DISK, LOCK_SECS, REGRAB_WINDOW_SECS, SwapCycle, SwapError, SwapResult,
    SwapSettings,
};
pub use health::{
    CatalogHealth, HealthError, HealthSource, Member, PROBE_MIN_CLEAN_FULL_AUDITS,
    PROBE_MIN_CLEAN_SPAN_SECS, Snapshot,
};
pub use import::{
    BlockReason, Blocked, ImportError, ImportMode, ImportPlan, ImportReport, ImportScope,
    ImportSearch, ImportWrite, MirrorKind, RadarrWriter, Recorded, SearchReport, SearchedTitle,
    SonarrWriter, request_follow_new, request_import_movies, request_import_series,
    request_mirror_search, run_import, run_search_cycle,
};
pub use metrics::{Metrics, PREFIX};
pub use movies::{
    MovieAction, MoviePlan, MovieReadApi, MovieSyncError, mirrored_tmdb_ids, movie_key,
    plan_movie_dry_run, plan_movie_dry_run_catalogued, plan_movies,
};
pub use plan::{
    Action, EpisodeAction, EpisodeLists, Plan, PlanningError, SharedSeries, episode_file_count,
    plan_cycle, series_key, tag_ids,
};
pub use probe::{
    DIR_TO_NZB, PROBE_COUNT, PROBE_WINDOW_SECS, ProbeCycle, ProbeResult, ProbeSettings,
};
pub use service::{StartError, SyncHandle, start};
pub use swap::{DriveError, DriveOutcome, StepExecutor, SwapId, drive_swap};
pub use syncer::{
    CycleResult, MirrorSearch, PairSyncer, ProbePreview, ReadApi, SyncError, spawn_dry_run,
    spawn_dry_run_with,
};
pub use view::{EpisodeOwner, SharedSnapshot, SyncSnapshot};
