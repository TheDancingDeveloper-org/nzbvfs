//! Repeat reads of one segment are served from memory (#32).
//!
//! The kernel asks for a ~740 KB segment in several FUSE requests. Each one
//! used to re-open, re-read and re-checksum the segment file, and touch the
//! SQLite index; the fetcher now keeps the last few decoded segments.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use bytes::Bytes;
use nzbvfs_article::{ArticleError, ArticleSource, Decoded, MessageId, Presence, SizeHint};
use nzbvfs_cache::{CacheConfig, Fetcher, SegmentCache};

struct CountingSource {
    calls: AtomicUsize,
}

impl ArticleSource for CountingSource {
    async fn fetch(&self, _id: &MessageId, _hint: SizeHint) -> Result<Decoded, ArticleError> {
        self.calls.fetch_add(1, Ordering::Relaxed);
        Ok(Decoded {
            begin: 0,
            end: 4096,
            data: Bytes::from(vec![3u8; 4096]),
            crc_ok: Some(true),
            meta: Default::default(),
        })
    }

    async fn exists(&self, _id: &MessageId) -> Presence {
        Presence::Present
    }
}

#[tokio::test]
async fn repeat_reads_of_one_segment_skip_the_store() {
    let tmp = tempfile::tempdir().unwrap();
    let cache = Arc::new(
        SegmentCache::open(CacheConfig::new(tmp.path().join("cache"), 1024 * 1024)).unwrap(),
    );
    let fetcher = Fetcher::new(
        CountingSource {
            calls: AtomicUsize::new(0),
        },
        cache.clone(),
    );
    let id = MessageId::new("hot@cache.test");

    let first = fetcher.get(&id, SizeHint::default()).await.unwrap();
    for _ in 0..6 {
        let again = fetcher.get(&id, SizeHint::default()).await.unwrap();
        assert_eq!(again.data, first.data);
    }

    assert_eq!(fetcher.source().calls.load(Ordering::Relaxed), 1);
    assert_eq!(fetcher.metrics().cache_hits, 6);
    assert_eq!(
        cache.stats().hits,
        0,
        "repeat reads must not go back to the segment file and index"
    );
}

#[tokio::test]
async fn the_hot_set_is_bounded() {
    let tmp = tempfile::tempdir().unwrap();
    let cache = Arc::new(
        SegmentCache::open(CacheConfig::new(tmp.path().join("cache"), 16 * 1024 * 1024)).unwrap(),
    );
    let fetcher = Fetcher::new(
        CountingSource {
            calls: AtomicUsize::new(0),
        },
        cache.clone(),
    );
    let ids: Vec<MessageId> = (0..40)
        .map(|n| MessageId::new(format!("s{n}@cache.test")))
        .collect();
    for id in &ids {
        fetcher.get(id, SizeHint::default()).await.unwrap();
    }
    // The oldest segment has left the hot set, so it is read from the store.
    fetcher.get(&ids[0], SizeHint::default()).await.unwrap();
    assert_eq!(cache.stats().hits, 1);
}
