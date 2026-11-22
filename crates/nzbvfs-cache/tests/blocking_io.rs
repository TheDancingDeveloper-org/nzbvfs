//! Cache file I/O does not hold the runtime worker (WI-4485 item 3).
//!
//! `SegmentCache::get` and `put` read and write files and the index. The
//! fetcher runs them on the blocking pool, so on a single-thread runtime a
//! task that is ready to run gets its turn while a disk read is in progress.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use bytes::Bytes;
use nzbvfs_article::{ArticleError, ArticleSource, Decoded, MessageId, Presence, SizeHint};
use nzbvfs_cache::{CacheConfig, Fetcher, SegmentCache};

struct NeverFetched {
    calls: AtomicUsize,
}

impl ArticleSource for NeverFetched {
    async fn fetch(&self, _id: &MessageId, _hint: SizeHint) -> Result<Decoded, ArticleError> {
        self.calls.fetch_add(1, Ordering::Relaxed);
        Err(ArticleError::Timeout)
    }

    async fn exists(&self, _id: &MessageId) -> Presence {
        Presence::Present
    }
}

fn segment(len: usize) -> Decoded {
    Decoded {
        begin: 0,
        end: len as u64,
        data: Bytes::from(vec![9u8; len]),
        crc_ok: Some(true),
        meta: Default::default(),
    }
}

/// A disk hit on a current-thread runtime lets a ready task run while the
/// segment file is read. Before the change the read ran inline, so the other
/// task got no turn until the read had returned.
#[tokio::test(flavor = "current_thread")]
async fn a_disk_cache_read_does_not_hold_the_runtime_thread() {
    let tmp = tempfile::tempdir().unwrap();
    let cache = Arc::new(
        SegmentCache::open(CacheConfig::new(tmp.path().join("cache"), 16 << 20)).unwrap(),
    );
    let id = MessageId::new("blocking@cache.test");
    cache.put(&id, &segment(512 * 1024)).unwrap();

    let source = NeverFetched {
        calls: AtomicUsize::new(0),
    };
    let fetcher = Fetcher::new(source, cache.clone());

    let ticks = Arc::new(AtomicUsize::new(0));
    let ticker = {
        let ticks = ticks.clone();
        tokio::spawn(async move {
            for _ in 0..10_000 {
                ticks.fetch_add(1, Ordering::Relaxed);
                tokio::task::yield_now().await;
            }
        })
    };

    let decoded = fetcher.get(&id, SizeHint::default()).await.unwrap();
    assert_eq!(decoded.data.len(), 512 * 1024);
    assert_eq!(fetcher.source().calls.load(Ordering::Relaxed), 0);
    assert!(
        ticks.load(Ordering::Relaxed) > 0,
        "the other task must run while the segment file is read"
    );
    ticker.abort();
}

/// A miss on a current-thread runtime fetches, writes through to disk and
/// serves the bytes; the write is visible to a later read from the store.
#[tokio::test(flavor = "current_thread")]
async fn a_miss_writes_through_on_a_single_thread_runtime() {
    struct OneSegment;
    impl ArticleSource for OneSegment {
        async fn fetch(&self, _id: &MessageId, _hint: SizeHint) -> Result<Decoded, ArticleError> {
            Ok(segment(64 * 1024))
        }
        async fn exists(&self, _id: &MessageId) -> Presence {
            Presence::Present
        }
    }

    let tmp = tempfile::tempdir().unwrap();
    let cache = Arc::new(
        SegmentCache::open(CacheConfig::new(tmp.path().join("cache"), 16 << 20)).unwrap(),
    );
    let id = MessageId::new("writethrough@cache.test");
    let fetcher = Fetcher::new(OneSegment, cache.clone());

    let first = fetcher.get(&id, SizeHint::default()).await.unwrap();
    assert_eq!(first.data.len(), 64 * 1024);
    assert_eq!(fetcher.metrics().write_errors, 0);
    assert!(
        cache.get(&id).is_some(),
        "the write-through reached the store"
    );
}
