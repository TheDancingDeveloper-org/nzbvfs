//! #35: the article source moves the fetch counters on a real (mock-NNTP)
//! fetch. One test in this binary, so the deltas are exact.

use std::fs;

use atlas::config::UsenetServer;
use nzbvfs_article::telemetry::{self, ProviderOutcome};
use nzbvfs_article::{ArticleSource, AtlasArticleSource, MessageId};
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

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn fetches_move_article_bytes_latency_and_provider_counters() {
    let tmp = tempfile::tempdir().unwrap();
    let media = tmp.path().join("Episode.S01E01.mkv");
    let data: Vec<u8> = (0..48 * 1024u32)
        .map(|n| (n.wrapping_mul(2654435761) >> 7) as u8)
        .collect();
    fs::write(&media, &data).unwrap();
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
    let posted = fixture.releases[0]
        .posted_file("Episode.S01E01.mkv")
        .unwrap();
    let id = MessageId::parse(&posted.articles[0].message_id).unwrap();

    let missing_first = MockNntpServer::start(
        fixture.store.clone(),
        MockServerConfig::default().missing([id.as_str()]),
    )
    .await
    .unwrap();
    let good = MockNntpServer::start(fixture.store.clone(), MockServerConfig::default())
        .await
        .unwrap();
    let first_label = format!("127.0.0.1:{}", missing_first.port());
    let good_label = format!("127.0.0.1:{}", good.port());
    let source = AtlasArticleSource::new(&[
        server_config(missing_first.port(), 1),
        server_config(good.port(), 2),
    ]);

    let t = telemetry::global();
    let before = t.snapshot();

    // Succeeds on the second provider after the first says 430.
    let decoded = source.fetch(&id, Default::default()).await.unwrap();
    assert_eq!(decoded.data.as_ref(), data);
    let after_ok = t.snapshot();
    assert_eq!(after_ok.articles_requested - before.articles_requested, 1);
    assert_eq!(after_ok.articles_fetched - before.articles_fetched, 1);
    assert_eq!(after_ok.articles_failed, before.articles_failed);
    assert_eq!(
        after_ok.fetch_bytes - before.fetch_bytes,
        data.len() as u64,
        "bytes are decoded article bytes"
    );
    assert_eq!(after_ok.latency_count - before.latency_count, 1);
    assert_eq!(after_ok.inflight, 0, "the gauge returns to zero");
    assert_eq!(t.provider_count(&first_label, ProviderOutcome::Missing), 1);
    assert_eq!(t.provider_count(&good_label, ProviderOutcome::Ok), 1);

    // An article no server has is a failed fetch.
    let unknown = MessageId::parse("nothere@telemetry.test").unwrap();
    source
        .fetch(&unknown, Default::default())
        .await
        .unwrap_err();
    let after_err = t.snapshot();
    assert_eq!(
        after_err.articles_requested - after_ok.articles_requested,
        1
    );
    assert_eq!(after_err.articles_failed - after_ok.articles_failed, 1);
    assert_eq!(after_err.articles_fetched, after_ok.articles_fetched);
    assert_eq!(after_err.latency_count - after_ok.latency_count, 1);
    assert_eq!(after_err.inflight, 0);

    // The text form carries every article-level family with help text.
    let text = telemetry::render();
    for name in [
        "nzbvfs_articles_requested_total",
        "nzbvfs_articles_fetched_total",
        "nzbvfs_articles_failed_total",
        "nzbvfs_fetch_bytes_total",
    ] {
        assert!(text.contains(&format!("# HELP {name} ")), "{name} help");
        assert!(
            text.contains(&format!("# TYPE {name} counter")),
            "{name} type"
        );
    }
    assert!(text.contains("# TYPE nzbvfs_fetch_latency_seconds histogram"));
    assert!(text.contains("nzbvfs_fetch_latency_seconds_bucket{client=\"atlas\",le=\"+Inf\"}"));
    assert!(text.contains("# TYPE nzbvfs_fetches_in_flight gauge"));
    assert!(text.contains(&format!(
        "nzbvfs_provider_fetches_total{{provider=\"{good_label}\",outcome=\"ok\"}} 1"
    )));
}
