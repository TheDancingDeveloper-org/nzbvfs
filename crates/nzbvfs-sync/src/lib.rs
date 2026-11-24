//! Per-episode ownership planner and the dry-run sync task (WI-4538, S3).
//!
//! The planner is a port of the arr-sync sidecar's `ownership.py`. The task
//! reads both Sonarr instances with GETs only and logs what it would do. It
//! cannot write: it is built on [`ReadApi`], which has no write methods.

mod metrics;
mod plan;
mod syncer;

pub use metrics::{Metrics, PREFIX};
pub use plan::{
    Action, EpisodeAction, EpisodeLists, Plan, PlanningError, SharedSeries, episode_file_count,
    plan_cycle, series_key, tag_ids,
};
pub use syncer::{CycleResult, PairSyncer, ReadApi, SyncError, spawn_dry_run};
