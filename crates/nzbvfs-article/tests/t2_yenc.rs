//! T2: a fixture whose `=ybegin size/name/total` lie still decodes by the
//! truthful `=ypart` extents, and an absurd extent is refused.

use std::fs;

use atlas::config::UsenetServer;
use nzbvfs_article::{ArticleSource, AtlasArticleSource, SizeHint};
use nzbvfs_fixture::fixture::{FixtureKind, FixtureOptions, generate};
use nzbvfs_fixture::nntp::{MockNntpServer, MockServerConfig};
use nzbvfs_fixture::yenc::PostOptions;

fn server_config(port: u16) -> UsenetServer {
    let mut server = UsenetServer::new("127.0.0.1", "fixture", "fixture", port);
    server.ssl = Some(false);
    server.compress = Some(false);
    server.connections = Some(2);
    server
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn randomised_ybegin_articles_decode_by_their_extents() {
    let tmp = tempfile::tempdir().unwrap();
    let media = tmp.path().join("Episode.S01E01.mkv");
    let data: Vec<u8> = (0..10_000u32)
        .map(|n| n.wrapping_mul(2654435761) as u8)
        .collect();
    fs::write(&media, &data).unwrap();

    let fixture = generate(
        &media,
        &tmp.path().join("fixture"),
        &FixtureOptions {
            kinds: vec![FixtureKind::Plain],
            post: PostOptions {
                article_size: 3000,
                randomise_ybegin: true,
                ..Default::default()
            },
            ..Default::default()
        },
    )
    .unwrap();

    let release = &fixture.releases[0];
    let posted = release.posted_file("Episode.S01E01.mkv").unwrap();
    let server = MockNntpServer::start(fixture.store.clone(), MockServerConfig::default())
        .await
        .unwrap();
    let source = AtlasArticleSource::new(&[server_config(server.port())]);

    let mut decoded = Vec::new();
    for article in &posted.articles {
        let article = source
            .fetch(
                &nzbvfs_article::MessageId::parse(&article.message_id).unwrap(),
                SizeHint::encoded(article.bytes as u64),
            )
            .await
            .unwrap();
        assert_eq!(article.crc_ok, Some(true));
        assert!(
            article
                .meta
                .name
                .as_deref()
                .is_some_and(|name| name.contains(".wrong-")),
            "the randomised name is what the header said: {:?}",
            article.meta.name
        );
        assert_ne!(
            article.meta.header_size,
            Some(article.end),
            "the header's size is not the authoritative end"
        );
        decoded.extend_from_slice(&article.data);
    }

    assert_eq!(decoded, data, "extents reassemble the posted file");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_article_with_an_absurd_extent_is_refused() {
    let store = nzbvfs_fixture::ArticleStore::new();
    let mut body = b"=ybegin part=1 total=2 line=128 size=9 name=x\r\n\
                     =ypart begin=1 end=4294967296\r\n"
        .to_vec();
    body.extend_from_slice(b"hi");
    body.extend_from_slice(b"\r\n=yend size=2 part=1 pcrc32=00000000\r\n");
    store.insert(nzbvfs_fixture::Article::new(
        "<huge@nzbvfs.fixture>",
        "huge",
        body,
    ));
    let server = MockNntpServer::start(store, MockServerConfig::default())
        .await
        .unwrap();

    let config = nzbvfs_article::SourceConfig {
        max_article_bytes: 1024,
        ..Default::default()
    };
    let source = AtlasArticleSource::with_config(&[server_config(server.port())], config);
    let error = source
        .fetch(
            &nzbvfs_article::MessageId::parse("<huge@nzbvfs.fixture>").unwrap(),
            SizeHint::default(),
        )
        .await
        .unwrap_err();
    assert!(
        error
            .to_string()
            .contains("exceeds the 1024-byte article bound"),
        "{error}"
    );
}
