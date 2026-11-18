//! The written nzbvfs config points at a live mock server and reads a posted
//! release back through Atlas.

use std::fs;
use std::time::Duration;

use atlas::config::UsenetServer;
use atlas::nntp::Conn;
use nzbvfs_fixture::config::{ServerEndpoint, load_nzbvfs_config, load_servers};
use nzbvfs_fixture::fixture::{FixtureOptions, generate};
use nzbvfs_fixture::nntp::{MockNntpServer, MockServerConfig};

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_config_it_writes_reaches_the_mock_and_serves_a_release() {
    let tmp = tempfile::tempdir().unwrap();
    let media = tmp.path().join("Episode.S01E01.mkv");
    fs::write(&media, vec![0x33; 8 * 1024]).unwrap();
    let fixture = generate(
        &media,
        &tmp.path().join("fixture"),
        &FixtureOptions::default(),
    )
    .unwrap();

    let server = MockNntpServer::start(fixture.store.clone(), MockServerConfig::default())
        .await
        .unwrap();
    fixture
        .write_config(vec![ServerEndpoint::new(
            "127.0.0.1",
            server.port(),
            "fixture",
            "fixture",
        )])
        .unwrap();

    let config = load_nzbvfs_config(&fixture.root).unwrap();
    assert_eq!(config.usenet.servers.len(), 1);
    let endpoint = &config.usenet.servers[0];
    assert_eq!(endpoint.port, server.port());
    assert!(!endpoint.ssl);

    let manifest = load_servers(&fixture.root).unwrap();
    assert_eq!(manifest.servers.len(), 1);

    let mut atlas_server = UsenetServer::new(
        &endpoint.host,
        &endpoint.username,
        &endpoint.password,
        endpoint.port,
    );
    atlas_server.ssl = Some(endpoint.ssl);
    atlas_server.compress = Some(false);
    let mut conn = Conn::open(&atlas_server, Duration::from_secs(5), false)
        .await
        .unwrap();
    let first = &fixture.article_ids[0];
    let body = conn.body(first).await.unwrap();
    assert!(
        !body.is_empty(),
        "the first posted article is served from the configured endpoint"
    );
}
