//! Release to member mapping: volume layout inference and `read_at`.
//!
//! Atlas supplies the NNTP pool, the archive readers and the PAR2 door;
//! `par-rs` is the repair engine behind that door. Both are re-exported here
//! as the crate's foundation so later items depend on one path, not two.

pub use atlas;
pub use nzbvfs_nzb;
pub use par_rs;
