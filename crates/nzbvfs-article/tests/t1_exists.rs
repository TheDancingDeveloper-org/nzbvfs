//! T1/T2 (WI-4448): `ArticleSource::exists` answers from STAT alone.
//!
//! Present, missing everywhere, missing on one and present on another, and a
//! timeout that must be Unknown and never Missing. Also: `exists` leaves the
//! miss cache and the fetch counters alone.

use std::fs;
use std::net::TcpListener;
use std::time::Duration;

use atlas::config::UsenetServer;
use nzbvfs_article::{
    ArticleError, ArticleSource, AtlasArticleSource, MessageId, Presence, SourceConfig,
};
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

fn label(port: u16) -> String {
    format!("127.0.0.1:{port}")
}

/// One release carrying one media article. Returns the store and its id.
fn make_fixture(root: &std::path::Path) -> (nzbvfs_fixture::Fixture, MessageId) {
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
    let id = MessageId::parse(&posted.articles[0].message_id).unwrap();
    (fixture, id)
}

/// A port that accepts TCP and then says nothing: every STAT times out.
fn silent_port() -> (u16, std::sync::mpsc::Sender<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    let (stop, done) = std::sync::mpsc::channel::<()>();
    std::thread::spawn(move || {
        let mut held = Vec::new();
        listener.set_nonblocking(true).unwrap();
        while done.try_recv().is_err() {
            if let Ok((socket, _)) = listener.accept() {
                held.push(socket);
            }
            std::thread::sleep(Duration::from_millis(5));
        }
    });
    (port, stop)
}

fn short_timeouts() -> SourceConfig {
    SourceConfig {
        connect_timeout: Duration::from_millis(300),
        body_deadline: Duration::from_millis(300),
        ..Default::default()
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_article_on_one_server_is_present() {
    let tmp = tempfile::tempdir().unwrap();
    let (fixture, id) = make_fixture(tmp.path());
    let server = MockNntpServer::start(fixture.store.clone(), MockServerConfig::default())
        .await
        .unwrap();

    let source = AtlasArticleSource::new(&[server_config(server.port(), 1)]);
    assert_eq!(source.exists(&id).await, Presence::Present);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_article_missing_on_every_server_is_missing_in_priority_order() {
    let tmp = tempfile::tempdir().unwrap();
    let (fixture, id) = make_fixture(tmp.path());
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

    // Deliberately out of order: the list is asked by priority, as fetch does.
    let source = AtlasArticleSource::new(&[
        server_config(second.port(), 2),
        server_config(first.port(), 1),
    ]);
    assert_eq!(
        source.exists(&id).await,
        Presence::Missing {
            tried: vec![label(first.port()), label(second.port())],
        }
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn missing_on_one_server_and_present_on_another_is_present() {
    let tmp = tempfile::tempdir().unwrap();
    let (fixture, id) = make_fixture(tmp.path());
    let first = MockNntpServer::start(
        fixture.store.clone(),
        MockServerConfig::default().missing([id.as_str()]),
    )
    .await
    .unwrap();
    let second = MockNntpServer::start(fixture.store.clone(), MockServerConfig::default())
        .await
        .unwrap();

    let source = AtlasArticleSource::new(&[
        server_config(first.port(), 1),
        server_config(second.port(), 2),
    ]);
    assert_eq!(source.exists(&id).await, Presence::Present);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_timeout_is_unknown_and_never_missing() {
    let (port, stop) = silent_port();
    let tmp = tempfile::tempdir().unwrap();
    let (_fixture, id) = make_fixture(tmp.path());

    let source = AtlasArticleSource::with_config(&[server_config(port, 1)], short_timeouts());
    let answer = source.exists(&id).await;
    let _ = stop.send(());
    assert!(
        matches!(answer, Presence::Unknown(ArticleError::Timeout)),
        "a silent server must be Unknown(Timeout), got {answer:?}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn missing_elsewhere_does_not_make_an_unanswered_server_missing() {
    let (silent, stop) = silent_port();
    let tmp = tempfile::tempdir().unwrap();
    let (fixture, id) = make_fixture(tmp.path());
    let missing = MockNntpServer::start(
        fixture.store.clone(),
        MockServerConfig::default().missing([id.as_str()]),
    )
    .await
    .unwrap();

    let source = AtlasArticleSource::with_config(
        &[server_config(missing.port(), 1), server_config(silent, 2)],
        short_timeouts(),
    );
    let answer = source.exists(&id).await;
    let _ = stop.send(());
    assert!(
        matches!(answer, Presence::Unknown(_)),
        "one server said missing and one never answered: must be Unknown, got {answer:?}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn exists_leaves_the_miss_cache_and_the_fetch_counters_alone() {
    let tmp = tempfile::tempdir().unwrap();
    let (fixture, id) = make_fixture(tmp.path());
    let server = MockNntpServer::start(
        fixture.store.clone(),
        MockServerConfig::default().missing([id.as_str()]),
    )
    .await
    .unwrap();

    let source = AtlasArticleSource::new(&[server_config(server.port(), 1)]);
    let before = source.metrics();
    assert!(matches!(source.exists(&id).await, Presence::Missing { .. }));
    assert_eq!(
        source.metrics(),
        before,
        "exists must not move fetch, miss or failover counters"
    );

    // Had exists written the miss cache, this fetch would skip the server
    // and report a cache hit instead of asking again.
    let _ = source.fetch(&id, Default::default()).await;
    let after = source.metrics();
    assert_eq!(
        after.miss_cache_hit, 0,
        "exists must not write the miss cache"
    );
}
