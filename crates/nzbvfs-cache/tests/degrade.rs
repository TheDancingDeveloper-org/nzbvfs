use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use bytes::Bytes;
use nzbvfs_article::{ArticleError, ArticleSource, Decoded, MessageId, Presence, SizeHint};
use nzbvfs_cache::{CacheConfig, Fetcher, SegmentCache};

struct MemorySource {
    id: MessageId,
    calls: AtomicUsize,
}

impl ArticleSource for MemorySource {
    async fn fetch(&self, id: &MessageId, _hint: SizeHint) -> Result<Decoded, ArticleError> {
        assert_eq!(id, &self.id);
        self.calls.fetch_add(1, Ordering::Relaxed);
        Ok(Decoded {
            begin: 0,
            end: 4096,
            data: Bytes::from(vec![7u8; 4096]),
            crc_ok: Some(true),
            meta: Default::default(),
        })
    }

    async fn exists(&self, _id: &MessageId) -> Presence {
        Presence::Present
    }
}

fn id() -> MessageId {
    MessageId::new("blocked@cache.test")
}

#[tokio::test]
async fn a_failed_cache_write_serves_from_memory_and_counts_it() {
    let tmp = tempfile::tempdir().unwrap();
    let cache =
        Arc::new(SegmentCache::open(CacheConfig::new(tmp.path().join("cache"), 1 << 20)).unwrap());
    let message_id = id();

    // Make the segment's shard impossible to create: its parent is a regular
    // file. That is the same failure shape a full disk gives a write.
    let shard = cache.path_for(&message_id).parent().unwrap().to_path_buf();
    std::fs::write(&shard, b"not a directory").unwrap();

    let source = MemorySource {
        id: message_id.clone(),
        calls: AtomicUsize::new(0),
    };
    let fetcher = Fetcher::new(source, cache.clone());

    let first = fetcher.get(&message_id, SizeHint::default()).await.unwrap();
    assert_eq!(first.data.len(), 4096, "bytes served from memory");
    assert_eq!(fetcher.metrics().write_errors, 1);
    assert_eq!(cache.stats().write_errors, 1);
    assert!(!cache.path_for(&message_id).is_file());
    assert!(cache.get(&message_id).is_none(), "nothing was indexed");

    let second = fetcher.get(&message_id, SizeHint::default()).await.unwrap();
    assert_eq!(second.data, first.data, "still no panic, still serving");
    // The store is broken, but the fetcher's in-memory hot set still holds
    // the segment, so a repeat read does not go back to the source.
    assert_eq!(
        fetcher.source().calls.load(Ordering::Relaxed),
        1,
        "a broken store still serves repeat reads from the hot set"
    );

    // A read-only tree must not panic reads either.
    use std::os::unix::fs::PermissionsExt;
    std::fs::set_permissions(cache.root(), std::fs::Permissions::from_mode(0o500)).unwrap();
    let _ = cache.get(&message_id);
    std::fs::set_permissions(cache.root(), std::fs::Permissions::from_mode(0o700)).unwrap();
}

#[test]
fn a_zero_budget_store_never_panics_and_holds_nothing() {
    let tmp = tempfile::tempdir().unwrap();
    let cache = SegmentCache::open(CacheConfig::new(tmp.path(), 0)).unwrap();
    let id = id();
    for i in 0..5u8 {
        cache
            .put(
                &id,
                &Decoded {
                    begin: u64::from(i) * 100,
                    end: u64::from(i) * 100 + 100,
                    data: Bytes::from(vec![i; 100]),
                    crc_ok: None,
                    meta: Default::default(),
                },
            )
            .unwrap();
    }
    // Eviction runs on the background evictor, so wait for it to settle.
    let deadline = Instant::now() + Duration::from_secs(10);
    while Instant::now() < deadline && cache.used_bytes() != 0 {
        std::thread::sleep(Duration::from_millis(2));
    }
    assert_eq!(cache.used_bytes(), 0);
    assert!(cache.get(&id).is_none());
    // All five puts hit one key. Writes are fast now (no fsync), so several
    // can overwrite the row before the evictor wakes; how many evictions that
    // takes is timing, not behaviour.
    let evictions = cache.stats().evictions;
    assert!((1..=5).contains(&evictions), "evictions = {evictions}");
}
