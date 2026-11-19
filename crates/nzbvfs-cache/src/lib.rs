//! Durable decoded-segment cache: budgeted LRU keyed by message-id hash.
//!
//! One decoded article per file at `cache/<xx>/<hash>`, with a small header
//! that carries the message-id, its member extents and checksums. The LRU
//! index is sqlite, so re-opening the cache after a restart keeps both the
//! entries and their recency order. A write that leaves the cache over budget
//! only wakes a dedicated evictor thread; eviction never runs on the read
//! path. A failed cache write degrades to serving from memory.
//!
//! [`Fetcher`] combines the store with an
//! [`ArticleSource`](nzbvfs_article::ArticleSource): it reads through the
//! cache, deduplicates concurrent requests for one message-id, and writes
//! what it fetched. [`Readahead`] is the scheduler the engine drives with a
//! flat, member-ordered list of segment spans.

mod error;
mod fetcher;
mod key;
mod readahead;
mod stats;
mod store;

pub use error::CacheError;
pub use fetcher::{Fetcher, FetcherMetrics};
pub use readahead::{
    READAHEAD_MAX_BYTES, READAHEAD_MIN_BYTES, Readahead, ReadaheadPlan, SegmentSpan,
};
pub use stats::CacheStats;
pub use store::{CacheConfig, SegmentCache};

/// A repaired article goes through the same durable cache the fetcher reads,
/// so a read that timed out while the repair ran finds the article on retry.
impl nzbvfs_article::RepairSink for SegmentCache {
    fn store(&self, id: &nzbvfs_article::MessageId, decoded: &nzbvfs_article::Decoded) {
        let _ = self.put(id, decoded);
    }
}
