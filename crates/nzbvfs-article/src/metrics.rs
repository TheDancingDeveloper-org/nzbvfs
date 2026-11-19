use std::sync::atomic::{AtomicU64, Ordering};

/// A point-in-time copy of the source's counters.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Metrics {
    /// One per `ArticleSource::fetch` call.
    pub fetch: u64,
    /// One per server miss recorded, including CRC mismatches.
    pub miss: u64,
    /// One per additional server contacted within one fetch after the first.
    pub retry: u64,
    /// One per fetch that succeeded after an earlier server failed or was
    /// skipped from the miss cache.
    pub failover: u64,
    /// One per server skipped because the miss cache already had it.
    pub miss_cache_hit: u64,
}

/// The counters an [`crate::AtlasArticleSource`] maintains.
#[derive(Debug, Default)]
pub struct ArticleMetrics {
    fetch: AtomicU64,
    miss: AtomicU64,
    retry: AtomicU64,
    failover: AtomicU64,
    miss_cache_hit: AtomicU64,
}

impl ArticleMetrics {
    pub(crate) fn inc_fetch(&self) {
        self.fetch.fetch_add(1, Ordering::Relaxed);
    }

    pub(crate) fn inc_miss(&self) {
        self.miss.fetch_add(1, Ordering::Relaxed);
    }

    pub(crate) fn inc_retry(&self) {
        self.retry.fetch_add(1, Ordering::Relaxed);
    }

    pub(crate) fn inc_failover(&self) {
        self.failover.fetch_add(1, Ordering::Relaxed);
    }

    pub(crate) fn inc_miss_cache_hit(&self) {
        self.miss_cache_hit.fetch_add(1, Ordering::Relaxed);
    }

    pub fn snapshot(&self) -> Metrics {
        Metrics {
            fetch: self.fetch.load(Ordering::Relaxed),
            miss: self.miss.load(Ordering::Relaxed),
            retry: self.retry.load(Ordering::Relaxed),
            failover: self.failover.load(Ordering::Relaxed),
            miss_cache_hit: self.miss_cache_hit.load(Ordering::Relaxed),
        }
    }
}
