//! Article source over Atlas's NNTP pool: fetch, yEnc decode, verify, fail
//! over and remember misses.
//!
//! The rule the POC learned the hard way: `=ypart begin/end` are
//! authoritative. A contradicting `=ybegin` size/name/total is discarded,
//! the extents are kept, and an extent past the configured sanity bound is a
//! `Protocol` error rather than an allocation. A CRC mismatch is a miss, not
//! data.

mod atlas;
mod error;
mod metrics;
mod miss;
mod repair;
pub mod telemetry;
mod yenc;

pub use atlas::{AtlasArticleSource, SizeHint, SourceConfig};
pub use error::ArticleError;
pub use metrics::{ArticleMetrics, Metrics};
pub use miss::MissCache;
pub use nzbvfs_nzb::MessageId;
pub use repair::{
    RepairBudget, RepairCounters, RepairError, RepairMetrics, RepairSink, repair_blocks,
};
pub use yenc::{Decoded, YencMeta, decode_article};

/// Where decoded article bytes come from.
///
/// The trait is async and not object-safe on purpose: the engine holds one
/// concrete source and generic code can be monomorphised over it.
#[allow(async_fn_in_trait)]
pub trait ArticleSource: Send + Sync {
    fn fetch(
        &self,
        id: &MessageId,
        hint: SizeHint,
    ) -> impl std::future::Future<Output = Result<Decoded, ArticleError>> + Send;
}
