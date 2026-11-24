//! Per-episode ownership planner and the dry-run sync task (WI-4538, S3).
//!
//! The planner is a port of the arr-sync sidecar's `ownership.py`. The task
//! reads both Sonarr instances with GETs only and logs what it would do. It
//! cannot write: it is built on [`ReadApi`], which has no write methods.

mod config;
mod metrics;
mod plan;
mod service;
mod swap;
mod syncer;

pub use config::{
    ConfigError, InstanceSettings, Ladder, SyncConfig, SyncSettings, WRITES_IMPLEMENTED,
};
pub use metrics::{Metrics, PREFIX};
pub use plan::{
    Action, EpisodeAction, EpisodeLists, Plan, PlanningError, SharedSeries, episode_file_count,
    plan_cycle, series_key, tag_ids,
};
pub use service::{StartError, SyncHandle, start};
pub use swap::{DriveError, DriveOutcome, StepExecutor, SwapId, drive_swap};
pub use syncer::{CycleResult, PairSyncer, ReadApi, SyncError, spawn_dry_run};
