//! Release to member mapping: volume layout inference and `read_at`.
//!
//! Atlas supplies the NNTP pool, the archive readers and the PAR2 door;
//! `par-rs` is the repair engine behind that door. Both are re-exported here
//! as the crate's foundation so later items depend on one path, not two.
//!
//! The engine's contract is the POC's: one open, `size`, `name`, `read_at`.
//! It serves stored members from RAR4, RAR5 and 7z archives and plain files.
//! Password-protected RAR5 (`-p`, `-hp`) is served with the NZB's head
//! password. Compressed members, other encryption, and encryption with no
//! password are refused with [`OpenError::Unsupported`] at intake, never
//! guessed at; a file whose chunks, archive headers and yEnc
//! extents disagree is refused with [`OpenError::SizeMismatch`].

pub mod audit;
mod classify;
pub mod completeness;
mod engine;
mod error;
mod layout;
mod member;
mod memory;
mod open;
mod prefetch;
pub mod prewarm;
mod prewarm_glue;
pub mod probe;
mod rar5_crypt;
mod rar_layout;
mod recovery;
mod sevenz_map;
mod source;
pub mod suspect;
mod volume;

pub use atlas;
pub use nzbvfs_nzb;
pub use par_rs;

pub use classify::{ReleaseKind, classify, subject_name};
pub use engine::{DEFAULT_MAX_OPEN, Engine, Release};
pub use error::{OpenError, ReadError};
pub use layout::{
    Chunk, Container, Crypt, LAYOUT_VERSION, Layout, MemberLayout, SegmentRef, VolumeLayout,
    nzb_password,
};
pub use member::Member;
pub use memory::memory_metrics;
pub use prefetch::{
    PrefetchStats, SCALING_BUCKET, Speculation, StreamStat, TTFB_BUCKETS_S, WasteCause,
};
pub use prewarm_glue::MemberFetcher;
pub use recovery::{
    BACKGROUND_REPAIRS, Damage, NullRepairSink, ParityFileLayout, ParityLayout, RepairFailure,
    RepairOutcome, RepairPolicy, RepairSession, RepairState, RepairStatus, StreamSettings,
    StreamedStats,
};
pub use source::{ArticleError, ArticleSource, ByteSource, Decoded, MessageId, Presence, SizeHint};
