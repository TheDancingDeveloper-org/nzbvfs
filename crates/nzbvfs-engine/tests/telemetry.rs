//! #35: a sequential read plans a readahead window and the planned segments
//! are fetched in the background. One test in this binary.

use std::fs;
use std::sync::Arc;
use std::time::{Duration, Instant};

use atlas::config::UsenetServer;
use nzbvfs_article::telemetry;
use nzbvfs_article::{AtlasArticleSource, SourceConfig};
use nzbvfs_engine::{DEFAULT_MAX_OPEN, Engine};
use nzbvfs_fixture::fixture::{FixtureKind, FixtureOptions, generate};
use nzbvfs_fixture::nntp::{MockNntpServer, MockServerConfig};
use nzbvfs_fixture::yenc::PostOptions;
use nzbvfs_nzb::Nzb;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_read_plans_readahead_and_consumes_segments() {
    let tmp = tempfile::tempdir().unwrap();
    let media = tmp.path().join("Episode.S01E01.mkv");
    let data: Vec<u8> = (0..200 * 1024usize)
        .map(|n| (n.wrapping_mul(2_654_435_761) >> 11) as u8)
        .collect();
    fs::write(&media, &data).unwrap();
    let fixture = generate(
        &media,
        &tmp.path().join("fixture"),
        &FixtureOptions {
            kinds: vec![FixtureKind::Plain],
            post: PostOptions {
                article_size: 48 * 1024,
                ..Default::default()
            },
            ..Default::default()
        },
    )
    .unwrap();
    let nzb = Nzb::open(&fixture.release(FixtureKind::Plain).unwrap().nzb).unwrap();
    let server = MockNntpServer::start(fixture.store.clone(), MockServerConfig::default())
        .await
        .unwrap();
    let mut config = UsenetServer::new("127.0.0.1", "fixture", "fixture", server.port());
    config.ssl = Some(false);
    config.compress = Some(false);
    config.connections = Some(2);
    let source = Arc::new(AtlasArticleSource::with_config(
        &[config],
        SourceConfig::default(),
    ));
    // Intake learns the layout; the engine that serves reads from the stored
    // layout is the one with readahead, as after a restart.
    let layout = Engine::new(source.clone(), DEFAULT_MAX_OPEN)
        .open("plain", &nzb)
        .await
        .unwrap()
        .layout()
        .clone();
    let engine = Engine::new(source, DEFAULT_MAX_OPEN).with_prefetch(4);
    let release = engine.reopen("plain", layout, None).unwrap();
    let member = release.member(0).unwrap();

    let t = telemetry::global();
    let before = t.snapshot();
    let mut buf = vec![0u8; 16 * 1024];
    let read = member.read_at(0, &mut buf).await.unwrap();
    assert_eq!(&buf[..read], &data[..read]);

    let after = t.snapshot();
    assert!(
        after.readahead_plans > before.readahead_plans,
        "a window was planned"
    );
    let deadline = Instant::now() + Duration::from_secs(10);
    while t.snapshot().readahead_segments == before.readahead_segments && Instant::now() < deadline
    {
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    assert!(
        t.snapshot().readahead_segments > before.readahead_segments,
        "planned segments were consumed"
    );
}
