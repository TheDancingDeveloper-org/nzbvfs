use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use bytes::Bytes;
use nzbvfs_article::priority::{FetchClass, with_class};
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
            data: Bytes::from(vec![9u8; 4096]),
            crc_ok: Some(true),
            meta: Default::default(),
        })
    }

    async fn exists(&self, _id: &MessageId) -> Presence {
        Presence::Present
    }
}

#[tokio::test]
async fn intake_writes_are_kept_in_memory_while_stream_reads_write_through() {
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
    let intake_id = MessageId::new("intake@cache.test");

    with_class(
        FetchClass::Intake,
        fetcher.get(&intake_id, SizeHint::default()),
    )
    .await
    .unwrap();

    assert_eq!(cache.used_bytes(), 0, "intake must not write to disk");
    assert!(cache.get(&intake_id).is_none(), "intake must stay off disk");

    let stream_id = MessageId::new("stream@cache.test");
    with_class(
        FetchClass::Urgent,
        fetcher.get(&stream_id, SizeHint::default()),
    )
    .await
    .unwrap();

    assert!(
        cache.path_for(&stream_id).is_file(),
        "stream must write through"
    );
    assert!(
        cache.get(&stream_id).is_some(),
        "stream must reach disk cache"
    );
}
