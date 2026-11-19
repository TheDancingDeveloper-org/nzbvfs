//! Release to member mapping: volume layout inference and `read_at`.
//!
//! Atlas supplies the NNTP pool, the archive readers and the PAR2 door;
//! `par-rs` is the repair engine behind that door. Both are re-exported here
//! as the crate's foundation so later items depend on one path, not two.
//!
//! The engine's contract is the POC's: one open, `size`, `name`, `read_at`.
//! It serves stored members from RAR4, RAR5 and 7z archives and plain files.
//! Compressed or encrypted members are refused with [`OpenError::Unsupported`]
//! at intake, never guessed at; a file whose chunks, archive headers and yEnc
//! extents disagree is refused with [`OpenError::SizeMismatch`].

mod classify;
mod engine;
mod error;
mod layout;
mod member;
mod open;
mod rar_layout;
mod recovery;
mod source;
mod volume;

pub use atlas;
pub use nzbvfs_nzb;
pub use par_rs;

pub use classify::{ReleaseKind, classify, subject_name};
pub use engine::{DEFAULT_MAX_OPEN, Engine, Release};
pub use error::{OpenError, ReadError};
pub use layout::{
    Chunk, Container, LAYOUT_VERSION, Layout, MemberLayout, SegmentRef, VolumeLayout,
};
pub use member::Member;
pub use recovery::{
    NullRepairSink, ParityFileLayout, ParityLayout, RepairFailure, RepairPolicy, RepairSession,
    RepairState, RepairStatus,
};
pub use source::{ArticleError, ArticleSource, ByteSource, Decoded, MessageId, SizeHint};
