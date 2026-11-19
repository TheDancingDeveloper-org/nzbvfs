use std::sync::Arc;

use atlas::config::UsenetServer;
use bytes::Bytes;
use nzbvfs_article::{AtlasArticleSource, Decoded, MessageId, SizeHint};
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
    let (a, b, c, d) = (id("a"), id("b"), id("c"), id("d"));
    let payload = |byte| segment(0, byte, 1000);

    {
        let cache = SegmentCache::open(CacheConfig::new(&root, 3 * 1000)).unwrap();
        cache.put(&a, &payload(1)).unwrap();
        cache.put(&b, &payload(2)).unwrap();
        cache.put(&c, &payload(3)).unwrap();
        assert!(cache.get(&a).is_some(), "touching a makes b the LRU");
        cache.put(&d, &payload(4)).unwrap();
        assert_eq!(cache.stats().evictions, 1);
        assert_eq!(cache.used_bytes(), 3000);
    }

    let cache = SegmentCache::open(CacheConfig::new(&root, 3 * 1000)).unwrap();
    assert_eq!(cache.used_bytes(), 3000, "the index kept its budget use");
    assert!(cache.get(&b).is_none(), "b was the LRU before the restart");
    for (message_id, byte) in [(&a, 1u8), (&c, 3), (&d, 4)] {
        let decoded = cache.get(message_id).expect("entry survived the restart");
        assert_eq!(decoded.data.as_ref(), vec![byte; 1000].as_slice());
    }
}

#[test]
fn reads_never_evict() {
    let tmp = tempfile::tempdir().unwrap();
    let (a, b, c) = (id("a"), id("b"), id("c"));
    let cache = SegmentCache::open(CacheConfig::new(tmp.path(), 1000)).unwrap();
    for (message_id, byte) in [(&a, 1u8), (&b, 2), (&c, 3)] {
        cache.put(message_id, &segment(0, byte, 1000)).unwrap();
    }
    let before = cache.stats();
    assert_eq!(before.evictions, 2, "each put evicted the previous entry");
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
    assert_eq!(zero.stats().evictions, 1);
    assert!(zero.get(&a).is_none());
    assert!(!zero.path_for(&a).exists());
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
