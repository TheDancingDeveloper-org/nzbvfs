//! The `nzbvfs_fetch_*` series carry a `client` label (WI-4493): a fetch on the
//! a4f source moves only the a4f series. One test in this binary, so the
//! global counters start at zero.

use atlas::config::UsenetServer;
use nzbvfs_article::telemetry::{self, Client};
use nzbvfs_article::{ArticleSource, MessageId, NzbNntpArticleSource};
use nzbvfs_fixture::fixture::{FixtureKind, FixtureOptions, generate};
use nzbvfs_fixture::nntp::MockNntpServer;
use nzbvfs_fixture::yenc::PostOptions;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_nzb_nntp_fetch_moves_only_the_nzb_nntp_series() {
    let tmp = tempfile::tempdir().unwrap();
    let media = tmp.path().join("Episode.S01E01.mkv");
    let data = vec![7u8; 8 * 1024];
    std::fs::write(&media, &data).unwrap();
    let fixture = generate(
        &media,
        &tmp.path().join("fixture"),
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
    let id = fixture.releases[0]
        .posted_file("Episode.S01E01.mkv")
        .unwrap()
        .articles[0]
        .message_id
        .clone();
    let id = MessageId::parse(&id).unwrap();
    let mock = MockNntpServer::start(fixture.store.clone(), Default::default())
        .await
        .unwrap();
    let mut server = UsenetServer::new("127.0.0.1", "fixture", "fixture", mock.port());
    server.ssl = Some(false);
    let source = NzbNntpArticleSource::new(&[server]);

    source.fetch(&id, Default::default()).await.unwrap();

    let t = telemetry::global();
    assert_eq!(t.client_requested(Client::NzbNntp), 1);
    assert_eq!(t.client_requested(Client::Atlas), 0);
    let text = telemetry::render();
    for line in [
        "nzbvfs_articles_fetched_total{client=\"nzb-nntp\"} 1",
        "nzbvfs_articles_fetched_total{client=\"atlas\"} 0",
        &format!(
            "nzbvfs_fetch_bytes_total{{client=\"nzb-nntp\"}} {}",
            data.len()
        ),
        "nzbvfs_fetches_in_flight{client=\"nzb-nntp\"} 0",
        "nzbvfs_fetch_latency_seconds_count{client=\"nzb-nntp\"} 1",
    ] {
        assert!(text.contains(line), "missing {line}\n{text}");
    }
}
