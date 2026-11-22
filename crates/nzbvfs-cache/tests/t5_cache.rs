use std::sync::Arc;
use std::time::{Duration, Instant};

use atlas::config::UsenetServer;
use bytes::Bytes;
use nzbvfs_article::{
    ArticleError, ArticleSource, AtlasArticleSource, Decoded, MessageId, Presence, SizeHint,
};
use nzbvfs_cache::{CacheConfig, Fetcher, SegmentCache};
use nzbvfs_fixture::fixture::{FixtureKind, FixtureOptions, generate};
use nzbvfs_fixture::nntp::{MockNntpServer, MockServerConfig};
use nzbvfs_fixture::yenc::PostOptions;

fn server_config(port: u16, priority: i64) -> UsenetServer {
    let mut server = UsenetServer::new("127.0.0.1", "fixture", "fixture", port);
    server.ssl = Some(false);
    server.compress = Some(false);
    server.connections = Some(2);
    server.priority = priority;
    server
}

fn id(name: &str) -> MessageId {
    MessageId::new(format!("{name}@cache.test"))
}

fn segment(begin: u64, byte: u8, len: usize) -> Decoded {
    let data = Bytes::from(vec![byte; len]);
    Decoded {
        begin,
        end: begin + len as u64,
        data,
        crc_ok: Some(true),
        meta: Default::default(),
    }
}

fn mode(path: &std::path::Path) -> u32 {
    use std::os::unix::fs::PermissionsExt;
    std::fs::metadata(path).unwrap().permissions().mode() & 0o777
}

/// Eviction now runs on its own thread; wait for it to settle instead of
/// asserting on the instant a write returns.
fn wait_until(mut condition: impl FnMut() -> bool) -> bool {
    let deadline = Instant::now() + Duration::from_secs(10);
    while Instant::now() < deadline {
        if condition() {
            return true;
        }
        std::thread::sleep(Duration::from_millis(2));
    }
    condition()
}

fn settled(cache: &SegmentCache, evictions: u64) -> bool {
    cache.stats().evictions >= evictions && cache.used_bytes() <= cache.budget_bytes()
}

/// A source that holds its reply until the test releases it, so the test
/// controls exactly when the fetched bytes reach `SegmentCache::put`.
struct GatedSource {
    started: tokio::sync::mpsc::UnboundedSender<()>,
    release: Arc<tokio::sync::Notify>,
    len: usize,
}

impl ArticleSource for GatedSource {
    async fn fetch(&self, _id: &MessageId, _hint: SizeHint) -> Result<Decoded, ArticleError> {
        self.started.send(()).expect("test is listening");
        self.release.notified().await;
        Ok(segment(0, 0x5a, self.len))
    }

    async fn exists(&self, _id: &MessageId) -> Presence {
        Presence::Present
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn write_through_then_hit_without_refetching() {
    let tmp = tempfile::tempdir().unwrap();
    let media = tmp.path().join("Episode.S01E01.mkv");
    let data: Vec<u8> = (0..128 * 1024u32)
        .map(|n| (n.wrapping_mul(2654435761) >> 7) as u8)
        .collect();
    std::fs::write(&media, &data).unwrap();
    let fixture = generate(
        &media,
        &tmp.path().join("fixture"),
        &FixtureOptions {
            kinds: vec![FixtureKind::Plain],
            post: PostOptions {
                article_size: 16 * 1024,
                ..Default::default()
            },
            ..Default::default()
        },
    )
    .unwrap();
    let server = MockNntpServer::start(fixture.store.clone(), MockServerConfig::default())
        .await
        .unwrap();
    let source = AtlasArticleSource::new(&[server_config(server.port(), 1)]);
    let cache = Arc::new(
        SegmentCache::open(CacheConfig::new(tmp.path().join("cache"), 8 * 1024 * 1024)).unwrap(),
    );
    let fetcher = Fetcher::new(source, cache.clone());

    let release = fixture.release(FixtureKind::Plain).unwrap();
    let posted = release.posted_file("Episode.S01E01.mkv").unwrap();
    let first_id = MessageId::parse(&posted.articles[0].message_id).unwrap();

    let first = fetcher.get(&first_id, SizeHint::default()).await.unwrap();
    assert_eq!(first.data.len(), 16 * 1024);
    assert_eq!((first.begin, first.end), (0, 16 * 1024));
    assert!(cache.path_for(&first_id).is_file(), "written through");
    assert_eq!(fetcher.source().metrics().fetch, 1);

    let cached = fetcher.get(&first_id, SizeHint::default()).await.unwrap();
    assert_eq!(cached.data, first.data);
    assert_eq!((cached.begin, cached.end), (first.begin, first.end));
    assert_eq!(cached.crc_ok, first.crc_ok);
    assert_eq!(
        fetcher.source().metrics().fetch,
        1,
        "the second get was served from the cache"
    );
    assert_eq!(fetcher.metrics().cache_hits, 1);
    assert_eq!(fetcher.metrics().source_fetches, 1);
    assert_eq!(cache.stats().used_bytes, 16 * 1024);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_gets_for_one_id_share_one_fetch() {
    let tmp = tempfile::tempdir().unwrap();
    let media = tmp.path().join("Episode.S01E01.mkv");
    std::fs::write(&media, vec![9u8; 64 * 1024]).unwrap();
    let fixture = generate(
        &media,
        &tmp.path().join("fixture"),
        &FixtureOptions {
            kinds: vec![FixtureKind::Plain],
            post: PostOptions {
                article_size: 16 * 1024,
                ..Default::default()
            },
            ..Default::default()
        },
    )
    .unwrap();
    let server = MockNntpServer::start(fixture.store.clone(), MockServerConfig::default())
        .await
        .unwrap();
    let source = AtlasArticleSource::new(&[server_config(server.port(), 1)]);
    let cache = Arc::new(
        SegmentCache::open(CacheConfig::new(tmp.path().join("cache"), 8 * 1024 * 1024)).unwrap(),
    );
    let fetcher = Arc::new(Fetcher::new(source, cache));

    let release = fixture.release(FixtureKind::Plain).unwrap();
    let posted = release.posted_file("Episode.S01E01.mkv").unwrap();
    let first_id = MessageId::parse(&posted.articles[0].message_id).unwrap();

    let mut tasks = Vec::new();
    for _ in 0..8 {
        let fetcher = fetcher.clone();
        let id = first_id.clone();
        tasks.push(tokio::spawn(async move {
            fetcher.get(&id, SizeHint::default()).await
        }));
    }
    for task in tasks {
        let decoded = task.await.unwrap().unwrap();
        assert_eq!(decoded.data.len(), 16 * 1024);
    }
    assert_eq!(
        fetcher.source().metrics().fetch,
        1,
        "eight concurrent gets issued one article fetch"
    );
    assert_eq!(fetcher.metrics().source_fetches, 1);
}

#[test]
fn survives_restart_with_its_lru_order() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path().join("cache");
    let cache = SegmentCache::open(CacheConfig::new(&root, 3 * 1000)).unwrap();

    // Assign roles by the on-disk key so a store that forgot the recency
    // order and fell back to `key ASC` would pick a different victim. `c` has
    // the largest key, `a` the next largest, `d` the smallest.
    let mut candidates: Vec<MessageId> = (0..6)
        .map(|n| MessageId::new(format!("lru-{n}@cache.test")))
        .collect();
    candidates.sort_by_key(|candidate| {
        cache
            .path_for(candidate)
            .file_name()
            .expect("a key file name")
            .to_owned()
    });
    let d = candidates[0].clone();
    let b = candidates[1].clone();
    let e = candidates[2].clone();
    let f = candidates[3].clone();
    let a = candidates[4].clone();
    let c = candidates[5].clone();
    let payload = |byte| segment(0, byte, 1000);

    {
        cache.put(&a, &payload(1)).unwrap();
        cache.put(&b, &payload(2)).unwrap();
        cache.put(&c, &payload(3)).unwrap();
        assert!(cache.get(&a).is_some(), "touching a makes b the LRU");
        cache.put(&d, &payload(4)).unwrap();
        assert!(wait_until(|| settled(&cache, 1)), "b was evicted");
        assert_eq!(cache.used_bytes(), 3000);
    }
    drop(cache);

    // Recency survives the restart as c, a, d (oldest first).
    let cache = SegmentCache::open(CacheConfig::new(&root, 3 * 1000)).unwrap();
    assert_eq!(cache.used_bytes(), 3000, "the index kept its budget use");
    assert!(cache.get(&b).is_none(), "b was the LRU before the restart");

    // A put after the restart must evict c: the row nobody touched since
    // before the restart. If opening had lost the order, insertion order
    // would pick a and key order would pick d.
    cache.put(&e, &payload(5)).unwrap();
    assert!(
        wait_until(|| settled(&cache, 1)),
        "c was evicted after the restart"
    );
    assert_eq!(cache.used_bytes(), 3000);
    assert!(!cache.path_for(&c).exists(), "c was the oldest row");
    assert!(cache.path_for(&a).is_file());
    assert!(cache.path_for(&d).is_file());
    assert!(cache.path_for(&e).is_file());

    // The next put evicts a, not d: the whole order survived, not just rows.
    cache.put(&f, &payload(6)).unwrap();
    assert!(wait_until(|| settled(&cache, 2)), "a was evicted next");
    assert_eq!(cache.used_bytes(), 3000);
    assert!(
        !cache.path_for(&a).exists(),
        "a was next in the pre-restart order"
    );
    assert!(cache.path_for(&d).is_file());
    assert!(cache.path_for(&e).is_file());
    assert!(cache.path_for(&f).is_file());
    assert_eq!(
        cache.get(&f).unwrap().data.as_ref(),
        vec![6u8; 1000].as_slice()
    );
}

#[test]
fn reads_never_evict() {
    let tmp = tempfile::tempdir().unwrap();
    let (a, b, c) = (id("a"), id("b"), id("c"));
    let cache = SegmentCache::open(CacheConfig::new(tmp.path(), 1000)).unwrap();
    for (message_id, byte) in [(&a, 1u8), (&b, 2), (&c, 3)] {
        cache.put(message_id, &segment(0, byte, 1000)).unwrap();
    }
    assert!(
        wait_until(|| settled(&cache, 2)),
        "the background evictor trimmed each over-budget write"
    );
    let before = cache.stats();
    assert_eq!(before.evictions, 2, "each put left one entry to evict");
    assert_eq!(before.used_bytes, 1000);

    let path = cache.path_for(&c);
    for _ in 0..50 {
        assert!(cache.get(&c).is_some());
        assert!(cache.get(&a).is_none(), "an evicted id is just a miss");
    }
    let after = cache.stats();
    assert_eq!(
        after.evictions, before.evictions,
        "fifty read-path misses and hits evicted nothing"
    );
    assert_eq!(after.used_bytes, 1000);
    assert!(path.is_file(), "the resident segment is untouched");

    let zero = SegmentCache::open(CacheConfig::new(tmp.path().join("zero"), 0)).unwrap();
    zero.put(&a, &segment(0, 1, 1000)).unwrap();
    assert!(wait_until(|| settled(&zero, 1)));
    assert_eq!(zero.stats().evictions, 1);
    assert!(zero.get(&a).is_none());
    assert!(!zero.path_for(&a).exists());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "flaky wall-clock assert on CI (2.1 s vs 1 s), tracked in Vogt; see the latest nzbvfs bug titled 'Flaky: nzbvfs-cache t5_cache'"]
async fn fetcher_get_returns_before_background_eviction() {
    const SEGMENT: usize = 1000;
    const SEEDED: u64 = 128;

    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path().join("cache");

    // Seed a durable store far larger than the budget the next open uses.
    {
        let cache = SegmentCache::open(CacheConfig::new(&root, SEEDED * SEGMENT as u64)).unwrap();
        for n in 0..SEEDED {
            cache
                .put(
                    &id(&format!("seed-{n}")),
                    &segment(n * SEGMENT as u64, n as u8, SEGMENT),
                )
                .unwrap();
        }
        assert_eq!(cache.used_bytes(), SEEDED * SEGMENT as u64);
    }

    // Re-opening restores the rows and their order; it neither reads nor
    // evicts, so the store starts far over its new budget.
    let cache = Arc::new(SegmentCache::open(CacheConfig::new(&root, SEGMENT as u64)).unwrap());
    assert!(cache.used_bytes() > cache.budget_bytes());
    // Hold the evictor so "the read path did not evict" is a fact, not a race
    // against a fast disk: while it is held the counters cannot move.
    cache.hold_eviction();

    let (started_tx, mut started_rx) = tokio::sync::mpsc::unbounded_channel();
    let release = Arc::new(tokio::sync::Notify::new());
    let source = GatedSource {
        started: started_tx,
        release: release.clone(),
        len: SEGMENT,
    };
    let fetcher = Arc::new(Fetcher::new(source, cache.clone()));

    let new_id = id("after-seed");
    let get = tokio::spawn({
        let fetcher = fetcher.clone();
        let new_id = new_id.clone();
        async move { fetcher.get(&new_id, SizeHint::default()).await }
    });

    // Hold the source in fetch. Nothing has been written, so nothing can
    // have been evicted yet.
    tokio::time::timeout(Duration::from_secs(10), started_rx.recv())
        .await
        .expect("fetch started")
        .expect("source signalled");
    assert!(cache.used_bytes() > cache.budget_bytes());

    // Release it. If `put` evicted inline, `get` could not return until the
    // whole 400-row backlog was gone; instead it returns while the store is
    // still over budget and the evictor is still working.
    let started = Instant::now();
    release.notify_one();
    let decoded = tokio::time::timeout(Duration::from_secs(10), get)
        .await
        .expect("get did not wait for eviction")
        .expect("get task")
        .expect("get result");
    let elapsed = started.elapsed();
    assert_eq!(decoded.data.len(), SEGMENT);
    assert!(
        elapsed < Duration::from_secs(1),
        "get returned promptly, in {elapsed:?}"
    );
    assert!(
        cache.used_bytes() > cache.budget_bytes(),
        "get returned while the store was still over budget"
    );
    assert_eq!(
        cache.stats().evictions,
        0,
        "the read path evicted nothing: the evictor was still held"
    );

    // And the background evictor then trims the store to the budget.
    cache.release_eviction();
    assert!(wait_until(|| settled(&cache, SEEDED)));
    assert_eq!(cache.used_bytes(), SEGMENT as u64);
    assert_eq!(cache.stats().evictions, SEEDED);
    assert!(
        cache.get(&new_id).is_some(),
        "the freshly written row survived"
    );
}

#[test]
fn cache_tree_is_private() {
    let tmp = tempfile::tempdir().unwrap();
    let cache = SegmentCache::open(CacheConfig::new(tmp.path().join("cache"), 4096)).unwrap();
    let a = id("a");
    cache.put(&a, &segment(0, 1, 1000)).unwrap();
    let path = cache.path_for(&a);

    assert_eq!(mode(cache.root()), 0o700, "cache root");
    assert_eq!(mode(path.parent().unwrap()), 0o700, "shard directory");
    assert_eq!(mode(&path), 0o600, "segment file");
}
