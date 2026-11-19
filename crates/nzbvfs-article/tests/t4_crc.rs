//! T4: a CRC mismatch is a miss, not data. One bad provider fails over to a
//! good copy; with no good copy the error is a typed `Corrupt`.

use std::fs;

use atlas::config::UsenetServer;
use nzbvfs_article::{ArticleError, ArticleSource, AtlasArticleSource, MessageId};
use nzbvfs_fixture::ArticleStore;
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

fn corrupt_fixture(root: &std::path::Path) -> (Vec<u8>, String, ArticleStore, ArticleStore) {
    let media = root.join("Episode.S01E01.mkv");
    let data: Vec<u8> = (0..32 * 1024u32)
        .map(|n| (n.wrapping_mul(2654435761) >> 3) as u8)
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
    let id = posted.articles[0].message_id.clone();

    let good = ArticleStore::new();
    for article_id in fixture.store.ids() {
        good.insert(fixture.store.get(&article_id).unwrap());
    }
    fixture.store.corrupt(&id).unwrap();
    (data, id, fixture.store, good)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_crc_mismatch_is_a_corrupt_error_not_data() {
    let tmp = tempfile::tempdir().unwrap();
    let (_data, id, corrupt, _good) = corrupt_fixture(tmp.path());
    let id = MessageId::parse(&id).unwrap();

    let server = MockNntpServer::start(corrupt, MockServerConfig::default())
        .await
        .unwrap();
    let source = AtlasArticleSource::new(&[server_config(server.port(), 1)]);

    let error = source.fetch(&id, Default::default()).await.unwrap_err();
    let ArticleError::Corrupt {
        crc_expected,
        crc_got,
    } = error
    else {
        panic!("expected Corrupt, got {error}");
    };
    assert_ne!(crc_expected, crc_got);
    assert_eq!(
        source.metrics().miss,
        1,
        "the corrupt article is recorded as a miss"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_corrupt_provider_fails_over_to_a_good_copy() {
    let tmp = tempfile::tempdir().unwrap();
    let (data, id, corrupt, good) = corrupt_fixture(tmp.path());
    let id = MessageId::parse(&id).unwrap();

    let bad = MockNntpServer::start(corrupt, MockServerConfig::default())
        .await
        .unwrap();
    let healthy = MockNntpServer::start(good, MockServerConfig::default())
        .await
        .unwrap();

    let source = AtlasArticleSource::new(&[
        server_config(healthy.port(), 2),
        server_config(bad.port(), 1),
    ]);
    let decoded = source.fetch(&id, Default::default()).await.unwrap();
    assert_eq!(decoded.data.as_ref(), data);
    assert_eq!(decoded.crc_ok, Some(true));
    let metrics = source.metrics();
    assert_eq!(metrics.miss, 1);
    assert_eq!(metrics.retry, 1);
    assert_eq!(metrics.failover, 1);
}
