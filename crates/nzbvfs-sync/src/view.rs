//! The read-only view the Sync page shows (WI-4664). It has no field for an
//! arr API key.

use std::sync::{Arc, RwLock};

pub use nzbvfs_catalog::{EpisodeOwner, SyncSnapshot};

/// `None` until the first planner run finishes.
pub type SharedSnapshot = Arc<RwLock<Option<SyncSnapshot>>>;
