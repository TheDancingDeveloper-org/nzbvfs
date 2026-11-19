use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use nzbvfs_article::{ArticleError, ArticleSource, Decoded, MessageId, SizeHint};
use tokio::sync::Mutex as AsyncMutex;

use crate::store::SegmentCache;

/// One fetcher's counters: reads served from the cache, fetches issued to the
/// article layer, and write-through failures that degraded to memory.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct FetcherMetrics {
    pub cache_hits: u64,
    pub cache_misses: u64,
    pub source_fetches: u64,
    pub write_errors: u64,
}

/// Cache plus article source, with single-flight fetches.
///
/// `get` reads through the cache. Concurrent requests for one message-id
/// share one fetch: the first holds a per-id gate and writes the result
/// through, the rest find it in the cache when the gate opens. A cache write
/// failure never fails the read; the bytes are served from memory and the
/// failure is counted.
pub struct Fetcher<S> {
    source: S,
    cache: Arc<SegmentCache>,
    gates: Mutex<HashMap<String, Arc<AsyncMutex<()>>>>,
    cache_hits: AtomicU64,
    cache_misses: AtomicU64,
    source_fetches: AtomicU64,
    write_errors: AtomicU64,
}

impl<S: ArticleSource> Fetcher<S> {
    pub fn new(source: S, cache: Arc<SegmentCache>) -> Self {
        Fetcher {
            source,
            cache,
            gates: Mutex::new(HashMap::new()),
            cache_hits: AtomicU64::new(0),
            cache_misses: AtomicU64::new(0),
            source_fetches: AtomicU64::new(0),
            write_errors: AtomicU64::new(0),
        }
    }

    pub fn source(&self) -> &S {
        &self.source
    }

    pub fn cache(&self) -> &Arc<SegmentCache> {
        &self.cache
    }

    pub fn metrics(&self) -> FetcherMetrics {
        FetcherMetrics {
            cache_hits: self.cache_hits.load(Ordering::Relaxed),
            cache_misses: self.cache_misses.load(Ordering::Relaxed),
            source_fetches: self.source_fetches.load(Ordering::Relaxed),
            write_errors: self.write_errors.load(Ordering::Relaxed),
        }
    }

    pub async fn get(&self, id: &MessageId, hint: SizeHint) -> Result<Decoded, ArticleError> {
        if let Some(decoded) = self.cache.get(id) {
            self.cache_hits.fetch_add(1, Ordering::Relaxed);
            return Ok(decoded);
        }
        self.cache_misses.fetch_add(1, Ordering::Relaxed);

        let gate = self.gate(id);
        let _guard = gate.lock().await;

        // Another caller may have completed the fetch while this one waited.
        if let Some(decoded) = self.cache.get(id) {
            self.cache_hits.fetch_add(1, Ordering::Relaxed);
            return Ok(decoded);
        }

        self.source_fetches.fetch_add(1, Ordering::Relaxed);
        let decoded = self.source.fetch(id, hint).await?;
        if self.cache.put(id, &decoded).is_err() {
            self.write_errors.fetch_add(1, Ordering::Relaxed);
        }
        Ok(decoded)
    }

    /// The per-id gate. Gates nobody is holding are pruned here, so a
    /// long-lived fetcher does not accumulate one entry per article ever
    /// fetched.
    fn gate(&self, id: &MessageId) -> Arc<AsyncMutex<()>> {
        let mut gates = self
            .gates
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        gates.retain(|_, gate| Arc::strong_count(gate) > 1);
        gates
            .entry(id.as_str().to_string())
            .or_insert_with(|| Arc::new(AsyncMutex::new(())))
            .clone()
    }
}
