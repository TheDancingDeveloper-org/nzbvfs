//! #35: the cache moves the hit, miss and eviction counters on the read path.
//! One test in this binary, so the deltas are exact.

use std::time::{Duration, Instant};

use bytes::Bytes;
use nzbvfs_article::telemetry;
use nzbvfs_article::{ArticleError, ArticleSource, Decoded, MessageId, Presence, SizeHint};
use nzbvfs_cache::{CacheConfig, Fetcher, SegmentCache};
use std::sync::Arc;

struct Fixed;

impl ArticleSource for Fixed {
    async fn fetch(&self, _id: &MessageId, _hint: SizeHint) -> Result<Decoded, ArticleError> {
        Ok(Decoded {
            begin: 0,
            end: 1000,
            data: Bytes::from(vec![7u8; 1000]),
            crc_ok: Some(true),
            meta: Default::default(),
        })
    }

    async fn exists(&self, _id: &MessageId) -> Presence {
        Presence::Present
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn reads_move_hit_miss_and_eviction_counters() {
    let tmp = tempfile::tempdir().unwrap();
    // Room for two 1000-byte segments, so the third write evicts one.
    let cache =
        Arc::new(SegmentCache::open(CacheConfig::new(tmp.path().join("cache"), 2500)).unwrap());
    let fetcher = Fetcher::new(Fixed, cache.clone());
    let t = telemetry::global();
    let before = t.snapshot();

    let a = MessageId::new("a@telemetry.test");
    fetcher.get(&a, Default::default()).await.unwrap();
    let after_miss = t.snapshot();
    assert_eq!(after_miss.cache_misses - before.cache_misses, 1);
    assert_eq!(after_miss.cache_hits, before.cache_hits);

    fetcher.get(&a, Default::default()).await.unwrap();
    let after_hit = t.snapshot();
    assert_eq!(after_hit.cache_hits - after_miss.cache_hits, 1);
    assert_eq!(after_hit.cache_misses, after_miss.cache_misses);

    for name in ["b", "c"] {
        let id = MessageId::new(format!("{name}@telemetry.test"));
        fetcher.get(&id, Default::default()).await.unwrap();
    }
    // Eviction runs on its own thread; wait for the outcome, not a duration.
    let deadline = Instant::now() + Duration::from_secs(10);
    while cache.stats().evictions == 0 && Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(2));
    }
    assert!(cache.stats().evictions >= 1, "the cache evicted");
    assert_eq!(
        t.snapshot().cache_evictions - before.cache_evictions,
        cache.stats().evictions,
        "the exported counter tracks the cache's own"
    );
    let text = telemetry::render();
    for name in [
        "nzbvfs_cache_hits_total",
        "nzbvfs_cache_misses_total",
        "nzbvfs_cache_evictions_total",
    ] {
        assert!(text.contains(&format!("# TYPE {name} counter")), "{name}");
    }
}
