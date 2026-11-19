//! T4, the non-CRC half: a rejected login is a typed `Auth` and a server
//! that never answers the greeting is a typed `Timeout`, both without
//! reaching the article at all.

use std::time::Duration;

use atlas::config::UsenetServer;
use nzbvfs_article::{ArticleError, ArticleSource, AtlasArticleSource, MessageId, SourceConfig};
use nzbvfs_fixture::fixture::{FixtureKind, FixtureOptions, generate};
use nzbvfs_fixture::nntp::{MockNntpServer, MockServerConfig};
use nzbvfs_fixture::yenc::PostOptions;

fn server_config(port: u16, password: &str) -> UsenetServer {
    let mut server = UsenetServer::new("127.0.0.1", "fixture", password, port);
    server.ssl = Some(false);
    server.compress = Some(false);
    server.connections = Some(1);
    server
}

fn fixture_message_id(root: &std::path::Path) -> String {
    let media = root.join("Episode.S01E01.mkv");
    std::fs::write(&media, b"one small article").unwrap();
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
    fixture.releases[0]
        .posted_file("Episode.S01E01.mkv")
        .unwrap()
        .articles[0]
        .message_id
        .clone()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_rejected_login_is_a_typed_auth_error() {
    let tmp = tempfile::tempdir().unwrap();
    let id = MessageId::parse(&fixture_message_id(tmp.path())).unwrap();

    let server = MockNntpServer::start(
        nzbvfs_fixture::ArticleStore::new(),
        MockServerConfig::new("fixture", "right-password"),
    )
    .await
    .unwrap();

    let source = AtlasArticleSource::new(&[server_config(server.port(), "wrong-password")]);
    let error = source.fetch(&id, Default::default()).await.unwrap_err();
    assert!(
        matches!(error, ArticleError::Auth),
        "expected Auth, got {error}"
    );
    assert_eq!(source.metrics().miss, 0, "a refusal is not a miss");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_server_that_never_greets_is_a_typed_timeout() {
    let tmp = tempfile::tempdir().unwrap();
    let id = MessageId::parse(&fixture_message_id(tmp.path())).unwrap();

    // Accepted by the kernel and then left silent: the greeting read times out.
    let silent = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = silent.local_addr().unwrap().port();

    let source = AtlasArticleSource::with_config(
        &[server_config(port, "fixture")],
        SourceConfig {
            connect_timeout: Duration::from_millis(150),
            body_deadline: Duration::from_millis(150),
            ..Default::default()
        },
    );
    let error = source.fetch(&id, Default::default()).await.unwrap_err();
    assert!(
        matches!(error, ArticleError::Timeout),
        "expected Timeout, got {error}"
    );
}
