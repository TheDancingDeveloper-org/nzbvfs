//! Reopening a stored catalogue row costs no NNTP.
//!
//! The parent opens a real fixture release (which does fetch articles), stores
//! its layout, then runs a fresh copy of this test binary. The child opens the
//! database and rebuilds the member from the stored layout while the parent
//! watches the mock server's counters. A byte read still fetches; this test is
//! about the reopen and the catalogue/member metadata, which is what §3.3
//! promises a restart costs.

use std::fs;
use std::sync::Arc;
use std::time::Duration;

use atlas::config::UsenetServer;
use nzbvfs_article::{AtlasArticleSource, SourceConfig};
use nzbvfs_catalog::{Catalog, NewMember, State};
use nzbvfs_engine::Engine;
use nzbvfs_fixture::fixture::{FixtureKind, FixtureOptions, generate};
use nzbvfs_fixture::nntp::{MockNntpServer, MockServerConfig};
use nzbvfs_fixture::yenc::PostOptions;
use nzbvfs_nzb::Nzb;

const MEMBER: &str = "Episode.S01E01.mkv";
const DB_ENV: &str = "NZBVFS_CATALOG_TEST_DB";
const PATH_ENV: &str = "NZBVFS_CATALOG_TEST_PATH";
const PORT_ENV: &str = "NZBVFS_CATALOG_TEST_PORT";
const SIZE_ENV: &str = "NZBVFS_CATALOG_TEST_SIZE";
const HELPER: &str = "reopen_member_in_fresh_process_helper";

fn server_config(port: u16) -> UsenetServer {
    let mut server = UsenetServer::new("127.0.0.1", "fixture", "fixture", port);
    server.ssl = Some(false);
    server.compress = Some(false);
    server.connections = Some(2);
    server.priority = 1;
    server
}

fn source(port: u16) -> Arc<AtlasArticleSource> {
    Arc::new(AtlasArticleSource::with_config(
        std::slice::from_ref(&server_config(port)),
        SourceConfig::default(),
    ))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn reopen_reads_member_metadata_in_a_fresh_process_with_zero_nntp() {
    let tmp = tempfile::tempdir().unwrap();
    let media = tmp.path().join(MEMBER);
    let data: Vec<u8> = (0u64..96 * 1024)
        .map(|n| (n.wrapping_mul(2_654_435_761).rotate_left(13) >> 11) as u8)
        .collect();
    fs::write(&media, &data).unwrap();
    let fixture = generate(
        &media,
        &tmp.path().join("fixture"),
        &FixtureOptions {
            kinds: vec![FixtureKind::Rar5],
            post: PostOptions {
                article_size: 32 * 1024,
                ..Default::default()
            },
            ..Default::default()
        },
    )
    .unwrap();
    let release = fixture.release(FixtureKind::Rar5).unwrap();
    let nzb = Nzb::open(&release.nzb).unwrap();
    let nzb_blob = fs::read(&release.nzb).unwrap();

    let server = MockNntpServer::start(fixture.store.clone(), MockServerConfig::default())
        .await
        .unwrap();
    let counts = server.request_counts();

    let engine = Engine::with_default_capacity(source(server.port()));
    let opened = engine.open("release", &nzb).await.unwrap();
    let layout = opened.layout().clone();
    let (member_name, member_size) = {
        let member = opened.member(0).unwrap();
        (member.name().to_string(), member.size())
    };
    assert_eq!(member_name, MEMBER);
    assert_eq!(member_size, data.len() as u64);
    assert!(
        counts.article_requests() > 0,
        "the intake open must fetch articles; otherwise the counter is not proof"
    );

    let db = tmp.path().join("catalog.sqlite");
    let path = "/downloads/tv/Episode.S01E01.mkv";
    let mtime = 1_700_000_042;
    {
        let catalog = Catalog::open(&db).unwrap();
        let id = catalog
            .insert(&NewMember::new(path, nzb_blob, 0, member_size, mtime))
            .unwrap();
        catalog.mark_ready(id, &layout, mtime).unwrap();
    }

    drop(opened);
    drop(engine);
    // Let any idle Atlas connection finish closing before the snapshot.
    tokio::time::sleep(Duration::from_millis(100)).await;
    let before_connections = counts.connections();
    let before_commands = counts.commands();
    let before_articles = counts.article_requests();

    let output = tokio::process::Command::new(std::env::current_exe().unwrap())
        .args(["--ignored", "--exact", HELPER, "--nocapture"])
        .env(DB_ENV, &db)
        .env(PATH_ENV, path)
        .env(PORT_ENV, server.port().to_string())
        .env(SIZE_ENV, member_size.to_string())
        .output()
        .await
        .unwrap();
    assert!(
        output.status.success(),
        "fresh-process reopen failed\nstdout:\n{}\nstderr:\n{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );

    assert_eq!(
        counts.connections(),
        before_connections,
        "reopen opened an NNTP connection"
    );
    assert_eq!(
        counts.commands(),
        before_commands,
        "reopen sent an NNTP command"
    );
    assert_eq!(
        counts.article_requests(),
        before_articles,
        "reopen fetched an article"
    );
}

/// Run by the parent above, in a fresh copy of this test binary.
#[test]
#[ignore = "helper for reopen_reads_member_metadata_in_a_fresh_process_with_zero_nntp"]
fn reopen_member_in_fresh_process_helper() {
    let db = std::env::var(DB_ENV).expect("parent sets the database path");
    let path = std::env::var(PATH_ENV).expect("parent sets the member path");
    let port: u16 = std::env::var(PORT_ENV)
        .expect("parent sets the mock server port")
        .parse()
        .expect("port is a number");
    let expected: u64 = std::env::var(SIZE_ENV)
        .expect("parent sets the member size")
        .parse()
        .expect("size is a number");

    let catalog = Catalog::open(db).expect("open the catalogue");
    let row = catalog
        .member(&path)
        .expect("read the catalogue")
        .expect("the row exists");
    assert_eq!(row.state, State::Ready);
    let layout = row
        .layout()
        .expect("parse the stored layout")
        .expect("ready row has a layout");
    let stat = catalog
        .stat(&path)
        .expect("stat the member")
        .expect("ready member stat");
    assert_eq!(stat.size, expected);

    let engine = Engine::with_default_capacity(source(port));
    let release = engine
        .reopen("release", layout, None)
        .expect("rebuild from layout");
    let member = release
        .member(row.member_index as usize)
        .expect("the stored member index exists");
    assert_eq!(member.size(), expected);
    assert_eq!(member.name(), MEMBER);
}
