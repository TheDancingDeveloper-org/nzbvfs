use std::collections::{HashMap, VecDeque};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use nzbvfs_article::priority::{FetchClass, current_class, is_read_ahead};
use nzbvfs_article::telemetry::Phase;
use nzbvfs_article::{ArticleError, ArticleSource, Decoded, MessageId, SizeHint};
use tokio::sync::Mutex as AsyncMutex;

use crate::store::SegmentCache;

/// Decoded segments kept in memory after a read. The kernel asks for a
/// segment in several requests (128 KiB to 1 MiB each, a segment is ~740 KB),
/// so without this every request re-reads and re-checksums the whole file.
/// `Decoded::data` is `Bytes`, so a hit is a reference-count bump.
const HOT_SEGMENTS: usize = 16;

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
    hot: Mutex<VecDeque<(String, Decoded)>>,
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
            hot: Mutex::new(VecDeque::with_capacity(HOT_SEGMENTS)),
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
        if let Some(decoded) = self.hot_get(id) {
            self.cache_hits.fetch_add(1, Ordering::Relaxed);
            nzbvfs_article::telemetry::global().cache_hit();
            return Ok(decoded);
        }
        if let Some(decoded) = self.cache_get(id).await {
            self.cache_hits.fetch_add(1, Ordering::Relaxed);
            nzbvfs_article::telemetry::global().cache_hit();
            self.hot_put(id, &decoded);
            return Ok(decoded);
        }
        self.cache_misses.fetch_add(1, Ordering::Relaxed);
        nzbvfs_article::telemetry::global().cache_miss();

        let gate = self.gate(id);
        let _guard = gate.lock().await;

        // Another caller may have completed the fetch while this one waited.
        let settled = match self.hot_get(id) {
            Some(decoded) => Some(decoded),
            None => self.cache_get(id).await,
        };
        if let Some(decoded) = settled {
            self.cache_hits.fetch_add(1, Ordering::Relaxed);
            nzbvfs_article::telemetry::global().cache_hit();
            self.hot_put(id, &decoded);
            return Ok(decoded);
        }

        self.source_fetches.fetch_add(1, Ordering::Relaxed);
        let decoded = self.source.fetch(id, hint).await?;
        // An intake check's bodies are not kept. A stream ranked behind
        // queues its read-ahead in the same class (WI-6419): that is.
        if current_class() != FetchClass::Intake || is_read_ahead() {
            let insert = std::time::Instant::now();
            if !self.cache_put(id, &decoded).await {
                self.write_errors.fetch_add(1, Ordering::Relaxed);
            }
            nzbvfs_article::telemetry::global().phase(Phase::CacheInsert, insert.elapsed());
        }
        self.hot_put(id, &decoded);
        Ok(decoded)
    }

    /// Read a segment from the disk cache. The store does file and index I/O,
    /// so it runs on the blocking pool: a runtime worker that other reads and
    /// prefetches share is never held for a disk read. A panicked blocking
    /// task counts as a miss, and the segment is fetched again.
    async fn cache_get(&self, id: &MessageId) -> Option<Decoded> {
        let cache = Arc::clone(&self.cache);
        let key = id.clone();
        tokio::task::spawn_blocking(move || cache.get(&key))
            .await
            .ok()
            .flatten()
    }

    /// Write a segment through to the disk cache on the blocking pool. Returns
    /// whether the write landed; a failed or panicked write is never fatal.
    async fn cache_put(&self, id: &MessageId, decoded: &Decoded) -> bool {
        let cache = Arc::clone(&self.cache);
        let key = id.clone();
        let value = decoded.clone();
        matches!(
            tokio::task::spawn_blocking(move || cache.put(&key, &value)).await,
            Ok(Ok(()))
        )
    }

    fn hot_get(&self, id: &MessageId) -> Option<Decoded> {
        let mut hot = self.hot.lock().unwrap_or_else(|e| e.into_inner());
        let index = hot.iter().position(|(key, _)| key == id.as_str())?;
        let entry = hot.remove(index)?;
        let decoded = entry.1.clone();
        hot.push_back(entry);
        Some(decoded)
    }

    fn hot_put(&self, id: &MessageId, decoded: &Decoded) {
        let mut hot = self.hot.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(index) = hot.iter().position(|(key, _)| key == id.as_str()) {
            hot.remove(index);
        }
        if hot.len() >= HOT_SEGMENTS {
            hot.pop_front();
        }
        hot.push_back((id.as_str().to_string(), decoded.clone()));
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
