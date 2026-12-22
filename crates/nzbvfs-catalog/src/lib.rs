//! sqlite catalogue of titles: path, NZB, member index, state, rename map.
//!
//! The catalogue is the durable half of an open release. A row is one member:
//! the NZB it came from, its index inside the release, its final size and
//! mtime once `ready`, and the serialised [`Layout`](nzbvfs_engine::Layout)
//! that lets a restart rebuild the member without asking NNTP anything.
//!
//! Directories are derived from the paths of `ready` rows. Every ancestor of
//! every leaf is therefore listable and stat-able, including one a rename
//! introduces after the fact. `mkdir` is the only operation that stores a
//! directory row, because an empty directory has no leaf to derive from.
//!
//! Paths are stored absolute and normalised: `/`, no `.` or `..`, no repeated
//! or trailing slashes. A path is unique in the schema (`members.path` is
//! `UNIQUE`, `directories.path` is the primary key); the API never relies on
//! a caller having checked first.

mod candidates;
mod catalog;
mod error;
mod health;
mod migrate;
mod mirror;
mod model;
mod packed;
mod path;
mod ready;
mod redact;
mod repair_jobs;
pub mod rules;
mod settings;
mod sync_state;
mod sync_view;

pub use candidates::{Candidate, CandidateKind, NewCandidate, Slot, SlotKind};
pub use catalog::{Catalog, CheckpointOutcome, ReleaseOrigin};
pub use error::{CatalogError, Result};
pub use health::LibraryRow;
pub use migrate::SCHEMA_VERSION;
pub use mirror::{ExternalSource, MirrorArr, MirrorItem, MirrorState};
pub use model::{DirEntry, EntryKind, Member, NewMember, RebindConflict, Stat, State};
pub use ready::{
    READY_ROOTS, ReadyBinding, ReadyCandidate, ReadyFailure, ReadyFile, ReadyNzb, ready_release_id,
};
pub use redact::redact_secrets;
pub use repair_jobs::{RepairJob, RepairJobState};
pub use settings::CANDIDATES_ENABLED_KEY;
pub use sync_state::{SwapRecord, SwapState};
pub use sync_view::{EpisodeOwner, SyncSnapshot};
