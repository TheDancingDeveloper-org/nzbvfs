//! Article source over Atlas's NNTP pool: fetch, yEnc decode, verify, fail
//! over and remember misses.
//!
//! The rule the POC learned the hard way: `=ypart begin/end` are
//! authoritative. A contradicting `=ybegin` size/name/total is discarded,
//! the extents are kept, and an extent past the configured sanity bound is a
//! `Protocol` error rather than an allocation. A CRC mismatch is a miss, not
//! data.

mod a4f;
mod atlas;
pub mod budget;
mod error;
mod metrics;
mod miss;
mod nzb_nntp;
pub mod priority;
mod provider_check;
mod repair;
mod retry;
pub mod stream;
pub mod telemetry;
pub mod viewer;
mod yenc;

pub use a4f::A4fArticleSource;
pub use atlas::{AtlasArticleSource, SizeHint, SourceConfig};
pub use budget::{BudgetPermit, GrantSource, IdleSockets, ServerBudget, SocketBudget};
pub use error::ArticleError;
pub use metrics::{ArticleMetrics, Metrics};
pub use miss::{Clock, MissCache, SystemClock};
pub use nzb_nntp::{
    DEFAULT_PIPELINE_DEPTH, DEFAULT_STAT_DEPTH, NzbNntpArticleSource, apply_direct_caps, direct_cap,
};
pub use nzbvfs_nzb::MessageId;
pub use priority::{FetchClass, HedgeConfig, PriorityArticleSource, PriorityStats, TraceSummary};
pub use provider_check::{ProviderCheckError, check_provider};
pub use repair::{
    RepairBudget, RepairCounters, RepairError, RepairMetrics, RepairSink, repair_blocks,
};
pub use retry::{RetryArticleSource, RetryPolicy};
pub use stream::{StreamBoard, StreamFirstConfig};
pub use yenc::{Decoded, YencMeta, decode_article};

/// The answer to "is this article on the provider?", given without fetching
/// its body.
///
/// `Unknown` covers every failure to ask (timeout, auth, protocol). It is
/// never a miss: a provider that did not answer says nothing about the
/// article.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Presence {
    /// Some server answered that it has the article.
    Present,
    /// Every server answered that it does not have the article. `tried` is
    /// in priority order.
    Missing { tried: Vec<String> },
    /// No server said the article is present, and at least one could not be
    /// asked to a conclusion.
    Unknown(ArticleError),
}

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

    /// Whether the article is present, without transferring its body. Does
    /// not write the miss cache or any playback counter.
    fn exists(&self, id: &MessageId) -> impl std::future::Future<Output = Presence> + Send;
}
