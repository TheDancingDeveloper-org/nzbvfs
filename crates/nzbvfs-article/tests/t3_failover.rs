//! T3: a 430 on the higher-priority server fails over to the next one, the
//! miss cache is consulted, priority order is respected, and expiry lets the
//! first server be asked again.

use std::fs;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use atlas::config::UsenetServer;
use nzbvfs_article::{
    ArticleError, ArticleSource, AtlasArticleSource, Clock, MessageId, SourceConfig,
};
use nzbvfs_fixture::Article;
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

/// A clock that only moves when the test says so. The miss cache's TTL is
/// measured on it, so wall time (and CI load) cannot expire an entry early.
#[derive(Debug)]
struct ManualClock {
    base: Instant,
    offset: Mutex<Duration>,
}

impl ManualClock {
    fn new() -> Arc<Self> {
        Arc::new(ManualClock {
            base: Instant::now(),
            offset: Mutex::new(Duration::ZERO),
        })
    }

    fn advance(&self, by: Duration) {
        *self.offset.lock().unwrap() += by;
    }
}

impl Clock for ManualClock {
    fn now(&self) -> Instant {
        self.base + *self.offset.lock().unwrap()
    }
}

fn make_fixture(root: &std::path::Path) -> (Vec<u8>, String, nzbvfs_fixture::Fixture) {
    let media = root.join("Episode.S01E01.mkv");
    let data: Vec<u8> = (0..48 * 1024u32)
        .map(|n| (n.wrapping_mul(2654435761) >> 7) as u8)
        .collect();
    fs::write(&media, &data).unwrap();
    let fixture = generate(
        &media,
        &root.join("fixture"),
        &FixtureOptions {
            kinds: vec![FixtureKind::Plain],
            post: PostOptions {
                article_size: 1 << 20,
                ..Default::default()
            },
            ..Default::default()
        },
    )
    .unwrap();
    let release = &fixture.releases[0];
    let posted = release.posted_file("Episode.S01E01.mkv").unwrap();
    assert_eq!(posted.articles.len(), 1, "one article carries the media");
    let id = posted.articles[0].message_id.clone();
    (data, id, fixture)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_missing_article_fails_over_and_the_miss_cache_holds_until_ttl() {
    let tmp = tempfile::tempdir().unwrap();
    let (data, id, fixture) = make_fixture(tmp.path());
    let id = MessageId::parse(&id).unwrap();

    let first = MockNntpServer::start(
        fixture.store.clone(),
        MockServerConfig::default().missing([id.as_str()]),
    )
    .await
    .unwrap();
    let second = MockNntpServer::start(fixture.store.clone(), MockServerConfig::default())
        .await
        .unwrap();

    // Deliberately out of order: the source must sort by priority.
    let clock = ManualClock::new();
    let source = AtlasArticleSource::with_config(
        &[
            server_config(second.port(), 2),
            server_config(first.port(), 1),
        ],
        SourceConfig {
            miss_ttl: Duration::from_millis(30),
            clock: clock.clone(),
            ..Default::default()
        },
    );

    let decoded = source.fetch(&id, Default::default()).await.unwrap();
    assert_eq!(decoded.data.as_ref(), data);
    let metrics = source.metrics();
    assert_eq!(metrics.fetch, 1);
    assert_eq!(metrics.miss, 1, "the 430 is recorded");
    assert_eq!(metrics.retry, 1);
    assert_eq!(metrics.failover, 1);
    assert_eq!(metrics.miss_cache_hit, 0);

    let decoded = source.fetch(&id, Default::default()).await.unwrap();
    assert_eq!(decoded.data.as_ref(), data);
    let metrics = source.metrics();
    assert_eq!(metrics.fetch, 2);
    assert_eq!(metrics.miss, 1, "no new server miss");
    assert_eq!(metrics.retry, 1, "the cached server was not contacted");
    assert_eq!(metrics.failover, 2);
    assert_eq!(metrics.miss_cache_hit, 1, "the miss cache was consulted");

    // Past the TTL on the injected clock: the expired entry must not hold.
    clock.advance(Duration::from_millis(80));
    let decoded = source.fetch(&id, Default::default()).await.unwrap();
    assert_eq!(decoded.data.as_ref(), data);
    let metrics = source.metrics();
    assert_eq!(metrics.fetch, 3);
    assert_eq!(
        metrics.miss, 2,
        "the expired entry no longer suppresses the ask"
    );
    assert_eq!(metrics.retry, 2);
    assert_eq!(metrics.failover, 3);
    assert_eq!(metrics.miss_cache_hit, 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_lower_priority_number_is_asked_first() {
    let tmp = tempfile::tempdir().unwrap();
    let (_data, id, fixture) = make_fixture(tmp.path());
    let id = MessageId::parse(&id).unwrap();

    let mut alternative = Article::new(
        id.as_str(),
        "alternative",
        nntmux_yenc::encode(b"alternative payload", b"alt.bin", 128, true).unwrap(),
    );
    alternative.message_id = id.as_str().to_string();
    let other = nzbvfs_fixture::ArticleStore::new();
    other.insert(alternative);

    let primary = MockNntpServer::start(fixture.store.clone(), MockServerConfig::default())
        .await
        .unwrap();
    let secondary = MockNntpServer::start(other, MockServerConfig::default())
        .await
        .unwrap();

    let source = AtlasArticleSource::new(&[
        server_config(secondary.port(), 2),
        server_config(primary.port(), 1),
    ]);
    let decoded = source.fetch(&id, Default::default()).await.unwrap();
    assert_ne!(
        decoded.data.as_ref(),
        b"alternative payload",
        "priority 1, not the first entry in the slice, served the article"
    );
    assert_eq!(source.metrics().failover, 0, "no failover was needed");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn every_server_missing_is_a_typed_missing_with_the_servers_tried() {
    let tmp = tempfile::tempdir().unwrap();
    let (_data, id, fixture) = make_fixture(tmp.path());
    let id = MessageId::parse(&id).unwrap();

    let first = MockNntpServer::start(
        fixture.store.clone(),
        MockServerConfig::default().missing([id.as_str()]),
    )
    .await
    .unwrap();
    let second = MockNntpServer::start(
        fixture.store.clone(),
        MockServerConfig::default().missing([id.as_str()]),
    )
    .await
    .unwrap();

    let source = AtlasArticleSource::new(&[
        server_config(second.port(), 2),
        server_config(first.port(), 1),
    ]);
    let error = source.fetch(&id, Default::default()).await.unwrap_err();
    let ArticleError::Missing { tried } = error else {
        panic!("expected Missing, got {error}");
    };
    assert_eq!(
        tried,
        vec![
            format!("127.0.0.1:{}", first.port()),
            format!("127.0.0.1:{}", second.port()),
        ],
        "tried is in priority order"
    );
    let metrics = source.metrics();
    assert_eq!(metrics.miss, 2);
    assert_eq!(metrics.retry, 1);
    assert_eq!(metrics.failover, 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_primary_miss_promotes_one_fallback_then_resumes_in_order() {
    let tmp = tempfile::tempdir().unwrap();
    let (data, id, fixture) = make_fixture(tmp.path());
    let id = MessageId::parse(&id).unwrap();
    let mut servers = Vec::new();
    let mut configs = Vec::new();
    for (key, priority, missing) in [
        ("primary", 0, true),
        ("peer", 0, true),
        ("fallback", 1, false),
        ("bonus", 1, true),
    ] {
        let mut config = MockServerConfig::default();
        if missing {
            config = config.missing([id.as_str()]);
        }
        let server = MockNntpServer::start(fixture.store.clone(), config)
            .await
            .unwrap();
        let mut provider = server_config(server.port(), priority);
        provider.key = Some(key.into());
        configs.push(provider);
        servers.push(server);
    }

    let source = AtlasArticleSource::new(&configs);
    for cached in 0..=1 {
        let decoded = source.fetch(&id, Default::default()).await.unwrap();
        assert_eq!(decoded.data.as_ref(), data);
        assert_eq!(source.metrics().miss, 1);
        assert_eq!(source.metrics().retry, 1);
        assert_eq!(source.metrics().miss_cache_hit, cached);
    }

    // Move the only good copy to the second primary.
    configs[1].port = servers[2].port();
    configs[2].port = servers[1].port();
    let source = AtlasArticleSource::new(&configs);
    let decoded = source.fetch(&id, Default::default()).await.unwrap();
    assert_eq!(decoded.data.as_ref(), data);
    assert_eq!(source.metrics().retry, 2);

    configs[1].port = servers[1].port();
    let source = AtlasArticleSource::new(&configs);
    let error = source.fetch(&id, Default::default()).await.unwrap_err();
    let ArticleError::Missing { tried } = error else {
        panic!("expected Missing, got {error}");
    };
    assert_eq!(tried, ["primary", "fallback", "peer", "bonus"]);
    assert_eq!(source.metrics().retry, 3);
}
