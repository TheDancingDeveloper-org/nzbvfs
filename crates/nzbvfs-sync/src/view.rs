//! The read-only view the Sync page shows (WI-4664). It has no field for an
//! arr API key.

use std::sync::{Arc, RwLock};

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct SyncSnapshot {
    /// `(arr name, version)`.
    pub arrs: Vec<(String, String)>,
    /// The ladder step, for example "dry-run".
    pub step: String,
    pub owners: Vec<OwnerRow>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct OwnerRow {
    pub series: String,
    pub season: u32,
    pub episode: u32,
    pub owner: String,
    pub reason: String,
}

/// `None` until the first planner run finishes.
pub type SharedSnapshot = Arc<RwLock<Option<SyncSnapshot>>>;
