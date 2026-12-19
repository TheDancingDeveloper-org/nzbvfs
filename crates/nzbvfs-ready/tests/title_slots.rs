//! One slot per title (WI-5816): a source whose slots are releases (as
//! nzb-explorer's are) binds the best release of each title at one path,
//! upgrades it when a better one opens, fails over to a standby when the
//! bound one leaves the feed, and keeps one folder when an imdb-only and a
//! tmdb-only release of one film are linked. A fake feed, the mock NNTP
//! fixture.

mod common;

use std::sync::Arc;
use std::time::Duration;

use common::*;
use nzbvfs_catalog::Catalog;
use nzbvfs_ready::{ReadyApi, ReadyItem, ReadySync, SyncConfig};

const PLAIN: &str = "/Movies/The Bourne Legacy (2012)/The Bourne Legacy (2012).mkv";

fn config() -> SyncConfig {
    SyncConfig {
        page_limit: 50,
        open_concurrency: 2,
        intake_concurrency: 4,
        retry_after: Duration::ZERO,
        one_slot_per_title: true,
        ..SyncConfig::default()
    }
}

/// One release of The Bourne Legacy, as the explorer source maps it.
fn release(slot: &str, name: &str, sha: &str, tmdb: i64, imdb: &str) -> ReadyItem {
    ReadyItem {
        slot: slot.into(),
        media_type: "movie".into(),
        title: "The Bourne Legacy".into(),
        year: 2012,
        tmdb_id: tmdb,
        imdb_id: imdb.into(),
        release_id: format!("rel-{slot}"),
        nzb_sha256: sha.into(),
        container: "mkv".into(),
        slot_since: 1_700_000_000,
        release_name: name.into(),
        posted_name: name.into(),
        release_size: 1,
        ..ReadyItem::default()
    }
}

/// The ready tree as `(path, served sha)`, sorted.
fn tree(catalog: &Catalog) -> Vec<(String, String)> {
    let mut rows: Vec<(String, String)> = catalog
        .ready_slots()
        .unwrap()
        .into_iter()
        .map(|b| (b.path, b.nzb_sha256))
        .collect();
    rows.sort();
    rows
}

struct Fixture {
    nntp: Nntp,
    vault: Arc<Vault>,
    catalog: Catalog,
    sync: ReadySync<nzbvfs_article::AtlasArticleSource>,
}

impl Fixture {
    async fn new() -> Self {
        let nntp = Nntp::start().await;
        let vault = Vault::new();
        let catalog = Catalog::open_in_memory().unwrap();
        let api: Arc<dyn ReadyApi> = vault.clone();
        let sync = ReadySync::new(catalog.clone(), nntp.engine(), api, config());
        Fixture {
            nntp,
            vault,
            catalog,
            sync,
        }
    }

    /// Post a release's file and register its NZB; returns the NZB sha.
    fn post(&self, name: &str, salt: usize) -> String {
        let bytes = media_bytes(40 * 1024 + salt, salt);
        let (nzb, _) = post(&self.nntp.store, &[(format!("{name}.mkv"), bytes)]);
        self.vault.add_nzb(nzb)
    }
}

const NORDIC: &str = "The.Bourne.Legacy.2012.NORDiC.1080p.WEB.H264-NORD";
const NORDIC2: &str = "The.Bourne.Legacy.2012.NORDiC.720p.WEB.H264-NORD";
const DON: &str = "The.Bourne.Legacy.2012.1080p.BluRay.x264-DON";
const UHD: &str = "The.Bourne.Legacy.2012.2160p.UHD.BluRay.REMUX-GRP";

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_better_release_upgrades_the_title_and_a_standby_takes_over_when_it_leaves() {
    let f = Fixture::new().await;
    let nordic = f.post(NORDIC, 1);
    let nordic2 = f.post(NORDIC2, 2);
    let don = f.post(DON, 3);

    // Two NORDiC copies: one folder, the better copy bound, no conflict.
    f.vault.bind(release("n1", NORDIC, &nordic, 0, "tt1194173"));
    f.vault
        .bind(release("n2", NORDIC2, &nordic2, 0, "tt1194173"));
    let report = f.sync.sync_once().await.unwrap();
    assert_eq!((report.bound, report.failed), (1, 0), "{report:?}");
    assert_eq!(tree(&f.catalog), [(PLAIN.to_string(), nordic.clone())]);

    // An English BluRay arrives with both ids: it is the same film (the
    // feed links the imdb id to the tmdb id), and it takes the same path.
    f.vault.bind(release("d1", DON, &don, 49040, "tt1194173"));
    let report = f.sync.sync_once().await.unwrap();
    assert_eq!((report.bound, report.failed), (1, 0), "{report:?}");
    assert_eq!(tree(&f.catalog), [(PLAIN.to_string(), don.clone())]);
    assert_eq!(
        f.catalog.ready_slot("d1").unwrap().unwrap().title_key,
        "movie:tmdb:49040"
    );

    // An idle pass changes nothing.
    let report = f.sync.sync_once().await.unwrap();
    assert_eq!(
        report.bound + report.unbound + report.failed,
        0,
        "{report:?}"
    );

    // The bound release leaves the feed: the best standby takes the path.
    f.vault.unbind("d1");
    let report = f.sync.sync_once().await.unwrap();
    assert_eq!(report.bound, 1, "{report:?}");
    assert_eq!(tree(&f.catalog), [(PLAIN.to_string(), nordic.clone())]);

    // Every release gone: nothing is served.
    f.vault.unbind("n1");
    f.vault.unbind("n2");
    f.sync.sync_once().await.unwrap();
    assert!(tree(&f.catalog).is_empty());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_better_release_that_will_not_open_leaves_the_bound_one_serving() {
    let f = Fixture::new().await;
    let don = f.post(DON, 3);
    f.vault.bind(release("d1", DON, &don, 49040, "tt1194173"));
    f.sync.sync_once().await.unwrap();
    assert_eq!(tree(&f.catalog), [(PLAIN.to_string(), don.clone())]);

    // A 2160p REMUX whose NZB the source no longer has (a final failure).
    let missing = "f".repeat(64);
    f.vault.bind(release("u1", UHD, &missing, 49040, ""));
    let report = f.sync.sync_once().await.unwrap();
    assert_eq!((report.bound, report.failed), (0, 1), "{report:?}");
    assert_eq!(tree(&f.catalog), [(PLAIN.to_string(), don.clone())]);

    // It is not tried again while it stands as it is.
    let fetches = f.vault.fetches.load(std::sync::atomic::Ordering::SeqCst);
    f.vault.bind(release("d1", DON, &don, 49040, "tt1194173"));
    f.sync.sync_once().await.unwrap();
    assert_eq!(
        f.vault.fetches.load(std::sync::atomic::Ordering::SeqCst),
        fetches
    );
    assert_eq!(tree(&f.catalog), [(PLAIN.to_string(), don)]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn imdb_only_and_tmdb_only_releases_of_one_film_share_one_folder() {
    let f = Fixture::new().await;
    let nordic = f.post(NORDIC, 1);
    let don = f.post(DON, 3);
    let uhd = f.post(UHD, 4);

    // imdb-only first, then tmdb-only: two titles as far as anyone knows.
    f.vault.bind(release("n1", NORDIC, &nordic, 0, "tt1194173"));
    f.vault.bind(release("d1", DON, &don, 49040, ""));
    f.sync.sync_once().await.unwrap();
    assert_eq!(tree(&f.catalog).len(), 2, "{:?}", tree(&f.catalog));

    // A release carrying both ids links them: the titles merge into one
    // folder, served by the best of the three.
    f.vault.bind(release("u1", UHD, &uhd, 49040, "tt1194173"));
    let report = f.sync.sync_once().await.unwrap();
    assert_eq!(report.failed, 0, "{report:?}");
    assert_eq!(tree(&f.catalog), [(PLAIN.to_string(), uhd)]);
    for slot in ["n1", "d1"] {
        assert!(f.catalog.ready_slot(slot).unwrap().is_none(), "{slot}");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_restart_keeps_the_standbys() {
    let nntp = Nntp::start().await;
    let vault = Vault::new();
    let tmp = tempfile::tempdir().unwrap();
    let db = tmp.path().join("c.sqlite");
    let api: Arc<dyn ReadyApi> = vault.clone();
    let post_one = |name: &str, salt: usize| {
        let bytes = media_bytes(40 * 1024 + salt, salt);
        let (nzb, _) = post(&nntp.store, &[(format!("{name}.mkv"), bytes)]);
        vault.add_nzb(nzb)
    };
    let nordic = post_one(NORDIC, 1);
    let don = post_one(DON, 3);
    vault.bind(release("n1", NORDIC, &nordic, 49040, "tt1194173"));
    vault.bind(release("d1", DON, &don, 49040, "tt1194173"));
    {
        let catalog = Catalog::open(&db).unwrap();
        let sync = ReadySync::new(catalog.clone(), nntp.engine(), api.clone(), config());
        sync.sync_once().await.unwrap();
        assert_eq!(tree(&catalog), [(PLAIN.to_string(), don.clone())]);
    }
    // After a restart the delta feed only says the bound one left; the
    // standby it learnt before the restart takes over.
    vault.unbind("d1");
    let catalog = Catalog::open(&db).unwrap();
    let sync = ReadySync::new(catalog.clone(), nntp.engine(), api, config());
    let report = sync.sync_once().await.unwrap();
    assert!(!report.full, "{report:?}");
    assert_eq!(tree(&catalog), [(PLAIN.to_string(), nordic)]);
}
