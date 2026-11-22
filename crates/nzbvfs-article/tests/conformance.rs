//! One conformance suite, run against every article source (WI-4493, WI-4496):
//! the Atlas, `a4f-nntp` and `nzb-nntp` paths must agree on fetch, a 430, a CRC
//! mismatch, failover by level, a refused login, a dead server and a dropped
//! (cancelled) fetch. The mock NNTP server is the same for both.

use std::fs;
use std::time::Duration;

use atlas::config::UsenetServer;
use nzbvfs_article::{
    A4fArticleSource, ArticleError, ArticleSource, AtlasArticleSource, MessageId,
    NzbNntpArticleSource, Presence, SourceConfig,
};
use nzbvfs_fixture::fixture::{FixtureKind, FixtureOptions, generate};
use nzbvfs_fixture::nntp::{MockNntpServer, MockServerConfig};
use nzbvfs_fixture::yenc::PostOptions;
use nzbvfs_fixture::{ArticleStore, Fixture};

fn server(port: u16, priority: i64, password: &str) -> UsenetServer {
    let mut server = UsenetServer::new("127.0.0.1", "fixture", password, port);
    server.ssl = Some(false);
    server.compress = Some(false);
    server.connections = Some(2);
    server.priority = priority;
    server
}

struct Posted {
    data: Vec<u8>,
    id: MessageId,
    fixture: Fixture,
}

fn post(root: &std::path::Path) -> Posted {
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
    let posted = fixture.releases[0]
        .posted_file("Episode.S01E01.mkv")
        .unwrap();
    assert_eq!(posted.articles.len(), 1, "one article carries the media");
    let id = MessageId::parse(&posted.articles[0].message_id).unwrap();
    Posted { data, id, fixture }
}

fn copy_of(store: &ArticleStore) -> ArticleStore {
    let copy = ArticleStore::new();
    for id in store.ids() {
        copy.insert(store.get(&id).unwrap());
    }
    copy
}

fn quick() -> SourceConfig {
    SourceConfig {
        connect_timeout: Duration::from_millis(300),
        body_deadline: Duration::from_millis(300),
        ..Default::default()
    }
}

macro_rules! conformance {
    ($suite:ident, $source:ty) => {
        mod $suite {
            use super::*;

            fn build(servers: &[UsenetServer], config: SourceConfig) -> $source {
                <$source>::with_config(servers, config)
            }

            #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
            async fn fetches_and_decodes_an_article() {
                let tmp = tempfile::tempdir().unwrap();
                let posted = post(tmp.path());
                let mock = MockNntpServer::start(posted.fixture.store.clone(), Default::default())
                    .await
                    .unwrap();
                let source = build(&[server(mock.port(), 1, "fixture")], Default::default());

                let decoded = source.fetch(&posted.id, Default::default()).await.unwrap();
                assert_eq!(decoded.data.as_ref(), posted.data);
                assert_eq!(decoded.begin, 0);
                assert_eq!(decoded.end, posted.data.len() as u64);
                assert_eq!(
                    source.exists(&posted.id).await,
                    Presence::Present,
                    "STAT agrees"
                );
            }

            #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
            async fn a_430_is_the_same_missing_error() {
                let tmp = tempfile::tempdir().unwrap();
                let posted = post(tmp.path());
                let mock = MockNntpServer::start(
                    posted.fixture.store.clone(),
                    MockServerConfig::default().missing([posted.id.as_str()]),
                )
                .await
                .unwrap();
                let label = format!("127.0.0.1:{}", mock.port());
                let source = build(&[server(mock.port(), 1, "fixture")], Default::default());

                let error = source
                    .fetch(&posted.id, Default::default())
                    .await
                    .unwrap_err();
                assert_eq!(
                    error,
                    ArticleError::Missing {
                        tried: vec![label.clone()]
                    }
                );
                assert_eq!(
                    source.exists(&posted.id).await,
                    Presence::Missing { tried: vec![label] }
                );
                // The miss is remembered: a second fetch skips the server.
                let before = mock.request_counts().article_requests();
                source
                    .fetch(&posted.id, Default::default())
                    .await
                    .unwrap_err();
                assert_eq!(mock.request_counts().article_requests(), before);
            }

            #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
            async fn a_crc_mismatch_is_corrupt_and_fails_over_to_a_good_copy() {
                let tmp = tempfile::tempdir().unwrap();
                let posted = post(tmp.path());
                let good = copy_of(&posted.fixture.store);
                posted.fixture.store.corrupt(posted.id.as_str()).unwrap();
                let bad = MockNntpServer::start(posted.fixture.store.clone(), Default::default())
                    .await
                    .unwrap();

                let alone = build(&[server(bad.port(), 1, "fixture")], Default::default());
                let error = alone
                    .fetch(&posted.id, Default::default())
                    .await
                    .unwrap_err();
                assert!(
                    matches!(error, ArticleError::Corrupt { .. }),
                    "expected Corrupt, got {error}"
                );

                let good = MockNntpServer::start(good, Default::default())
                    .await
                    .unwrap();
                let source = build(
                    &[
                        server(good.port(), 2, "fixture"),
                        server(bad.port(), 1, "fixture"),
                    ],
                    Default::default(),
                );
                let decoded = source.fetch(&posted.id, Default::default()).await.unwrap();
                assert_eq!(decoded.data.as_ref(), posted.data);
                assert_eq!(source.metrics().failover, 1);
            }

            #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
            async fn failover_follows_priority_not_list_order() {
                let tmp = tempfile::tempdir().unwrap();
                let posted = post(tmp.path());
                let first = MockNntpServer::start(
                    posted.fixture.store.clone(),
                    MockServerConfig::default().missing([posted.id.as_str()]),
                )
                .await
                .unwrap();
                let second =
                    MockNntpServer::start(posted.fixture.store.clone(), Default::default())
                        .await
                        .unwrap();
                // Deliberately out of order: the source must sort by level.
                let source = build(
                    &[
                        server(second.port(), 2, "fixture"),
                        server(first.port(), 1, "fixture"),
                    ],
                    Default::default(),
                );

                let decoded = source.fetch(&posted.id, Default::default()).await.unwrap();
                assert_eq!(decoded.data.as_ref(), posted.data);
                let metrics = source.metrics();
                assert_eq!(metrics.fetch, 1);
                assert_eq!(metrics.miss, 1, "the 430 is recorded");
                assert_eq!(metrics.retry, 1);
                assert_eq!(metrics.failover, 1);
                assert_eq!(first.request_counts().article_requests(), 1);
                assert_eq!(second.request_counts().article_requests(), 1);
            }

            #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
            async fn a_refused_login_is_auth() {
                let tmp = tempfile::tempdir().unwrap();
                let posted = post(tmp.path());
                let mock = MockNntpServer::start(
                    ArticleStore::new(),
                    MockServerConfig::new("fixture", "right-password"),
                )
                .await
                .unwrap();
                let source = build(&[server(mock.port(), 1, "wrong")], Default::default());
                let error = source
                    .fetch(&posted.id, Default::default())
                    .await
                    .unwrap_err();
                assert_eq!(error, ArticleError::Auth);
                assert_eq!(source.metrics().miss, 0, "a refusal is not a miss");
            }

            #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
            async fn a_silent_server_times_out_and_a_dropped_fetch_returns() {
                let tmp = tempfile::tempdir().unwrap();
                let posted = post(tmp.path());
                // Accepted by the kernel and then left silent.
                let silent = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
                let port = silent.local_addr().unwrap().port();

                let source = build(&[server(port, 1, "fixture")], quick());
                let error = source
                    .fetch(&posted.id, Default::default())
                    .await
                    .unwrap_err();
                assert_eq!(error, ArticleError::Timeout);

                // Cancel: a caller that gives up drops the future; it must
                // not hang on the silent server.
                let patient = build(
                    &[server(port, 1, "fixture")],
                    SourceConfig {
                        connect_timeout: Duration::from_secs(30),
                        body_deadline: Duration::from_secs(30),
                        ..Default::default()
                    },
                );
                let started = std::time::Instant::now();
                let outcome = tokio::time::timeout(
                    Duration::from_millis(150),
                    patient.fetch(&posted.id, Default::default()),
                )
                .await;
                assert!(outcome.is_err(), "the fetch was still waiting when dropped");
                assert!(started.elapsed() < Duration::from_secs(5));
            }
        }
    };
}

conformance!(atlas_source, AtlasArticleSource);
conformance!(a4f_source, A4fArticleSource);
conformance!(nzb_nntp_source, NzbNntpArticleSource);
