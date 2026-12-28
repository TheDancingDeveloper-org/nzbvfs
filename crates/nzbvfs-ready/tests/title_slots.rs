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

/// One episode of a show, as the explorer source maps it: tvdb and tmdb ids,
/// no title id.
fn show_episode(slot: &str, ep: i64, sha: &str) -> ReadyItem {
    ReadyItem {
        slot: slot.into(),
        media_type: "tv".into(),
        title: "Game of Thrones".into(),
        season: 1,
        episode: ep,
        tvdb_id: 121361,
        tmdb_id: 1399,
        release_id: format!("rel-{slot}"),
        nzb_sha256: sha.into(),
        container: "mkv".into(),
        slot_since: 1_700_000_000,
        release_name: format!("Game.of.Thrones.S01E{ep:02}.1080p.BluRay.x264-GRP"),
        release_size: 1,
        ..ReadyItem::default()
    }
}

fn episode_path(dir: &str, ep: i64) -> String {
    format!("/TV/{dir}/Season 01/{dir} - S01E{ep:02}.mkv")
}

/// Post one episode's file and register its NZB; returns the NZB sha.
fn post_episode(nntp: &Nntp, vault: &Arc<Vault>, ep: i64) -> String {
    let name = format!("Game.of.Thrones.S01E{ep:02}.1080p.BluRay.x264-GRP");
    let bytes = media_bytes(40 * 1024 + ep as usize, ep as usize);
    let (nzb, _) = post(&nntp.store, &[(format!("{name}.mkv"), bytes)]);
    vault.add_nzb(nzb)
}

/// An older catalogue: three episodes of one show bound first-come by the
/// pre-WI-5816 syncer, keyed `tv:tmdb:1399` (its title key preferred tmdb),
/// with no candidates. Returns the tree as `(path, sha)`.
async fn old_catalogue(
    nntp: &Nntp,
    vault: &Arc<Vault>,
    db: &std::path::Path,
) -> Vec<(String, String)> {
    let mut shas = Vec::new();
    for ep in 1..=3 {
        let sha = post_episode(nntp, vault, ep);
        vault.bind(show_episode(&format!("e{ep}"), ep, &sha));
        shas.push((episode_path("Game of Thrones", ep), sha));
    }
    let catalog = Catalog::open(db).unwrap();
    let api: Arc<dyn ReadyApi> = vault.clone();
    let old = SyncConfig {
        one_slot_per_title: false,
        ..config()
    };
    let sync = ReadySync::new(catalog.clone(), nntp.engine(), api, old);
    sync.sync_once().await.unwrap();
    assert_eq!(tree(&catalog), shas);
    for binding in catalog.ready_slots().unwrap() {
        assert_eq!(binding.title_key, "tv:tmdb:1399");
    }
    assert!(catalog.ready_candidates().unwrap().is_empty());
    shas
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_show_keyed_by_an_older_syncer_stays_in_one_folder_through_the_replay() {
    let nntp = Nntp::start().await;
    let vault = Vault::new();
    let tmp = tempfile::tempdir().unwrap();
    let db = tmp.path().join("c.sqlite");
    let shas = old_catalogue(&nntp, &vault, &db).await;

    // Restart with one slot per title: the feed replays from the start and
    // the show is now keyed by tvdb. Every episode stays where it was.
    let catalog = Catalog::open(&db).unwrap();
    let api: Arc<dyn ReadyApi> = vault.clone();
    let sync = ReadySync::new(catalog.clone(), nntp.engine(), api, config());
    assert_eq!(catalog.ready_seq().unwrap(), Some(0));
    let report = sync.sync_once().await.unwrap();
    assert_eq!(report.failed, 0, "{report:?}");
    assert_eq!(tree(&catalog), shas);
    for binding in catalog.ready_slots().unwrap() {
        assert_eq!(binding.title_key, "tv:tvdb:121361", "{binding:?}");
    }

    // A new episode joins the same folder.
    let sha = post_episode(&nntp, &vault, 4);
    vault.bind(show_episode("e4", 4, &sha));
    sync.sync_once().await.unwrap();
    let mut want = shas.clone();
    want.push((episode_path("Game of Thrones", 4), sha));
    assert_eq!(tree(&catalog), want);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_show_split_into_a_disambiguated_folder_keeps_its_folders() {
    let nntp = Nntp::start().await;
    let vault = Vault::new();
    let tmp = tempfile::tempdir().unwrap();
    let db = tmp.path().join("c.sqlite");
    let shas = old_catalogue(&nntp, &vault, &db).await;

    // The split an earlier build left: E03 in `[tvdb-121361]` under the new
    // key, its siblings in the plain folder under the old one.
    let catalog = Catalog::open(&db).unwrap();
    let mut split = catalog.ready_slot("e3").unwrap().unwrap();
    split.path = episode_path("Game of Thrones [tvdb-121361]", 3);
    split.title_key = "tv:tvdb:121361".into();
    catalog
        .ready_bind_replacing(&split, None, &["e3".to_string()])
        .unwrap();
    assert!(tree(&catalog).iter().any(|(path, _)| *path == split.path));

    let api: Arc<dyn ReadyApi> = vault.clone();
    let sync = ReadySync::new(catalog.clone(), nntp.engine(), api, config());
    let report = sync.sync_once().await.unwrap();
    assert_eq!(report.failed, 0, "{report:?}");
    // Published folders are never renamed (GH-169): the split stays as it was
    // and no further folder appears.
    let mut want = shas.clone();
    for (path, _) in &mut want {
        if *path == episode_path("Game of Thrones", 3) {
            *path = split.path.clone();
        }
    }
    want.sort();
    assert_eq!(tree(&catalog), want);
}

fn dirs(catalog: &Catalog) -> Vec<String> {
    let mut dirs: Vec<String> = tree(catalog)
        .into_iter()
        .map(|(path, _)| path.rsplit_once('/').unwrap().0.to_string())
        .collect();
    dirs.sort();
    dirs.dedup();
    dirs
}

fn mtime(catalog: &Catalog, path: &str) -> i64 {
    catalog.ready_stat(path).unwrap().unwrap().mtime
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_rebind_of_the_same_content_keeps_the_mtime_and_new_content_changes_it_once() {
    let f = Fixture::new().await;
    let nordic = f.post(NORDIC, 1);
    let don = f.post(DON, 3);
    f.vault.bind(release("n1", NORDIC, &nordic, 49040, ""));
    f.sync.sync_once().await.unwrap();
    let first = mtime(&f.catalog, PLAIN);
    assert_eq!(first, 1_700_000_000);

    // The feed re-binds the same release later (new revision, new
    // slot_since), and a refresh with no since at all: same time.
    let mut again = release("n1", NORDIC, &nordic, 49040, "");
    again.slot_since = 1_800_000_000;
    f.vault.bind(again);
    f.sync.sync_once().await.unwrap();
    assert_eq!(mtime(&f.catalog, PLAIN), first);
    let mut unset = release("n1", NORDIC, &nordic, 49040, "");
    unset.slot_since = 0;
    f.vault.bind(unset);
    f.sync.sync_once().await.unwrap();
    assert_eq!(mtime(&f.catalog, PLAIN), first);

    // A better release replaces the file: the time moves, once.
    let mut better = release("d1", DON, &don, 49040, "");
    better.slot_since = 1_800_000_500;
    f.vault.bind(better);
    f.sync.sync_once().await.unwrap();
    assert_eq!(tree(&f.catalog), [(PLAIN.to_string(), don.clone())]);
    let second = mtime(&f.catalog, PLAIN);
    assert_eq!(second, 1_800_000_500);
    let mut later = release("d1", DON, &don, 49040, "");
    later.slot_since = 1_900_000_000;
    f.vault.bind(later);
    f.sync.sync_once().await.unwrap();
    assert_eq!(mtime(&f.catalog, PLAIN), second);
    // The folder's own time follows its file.
    assert_eq!(
        mtime(&f.catalog, "/Movies/The Bourne Legacy (2012)"),
        second
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_published_folder_keeps_its_name_when_the_feed_renames_the_title() {
    let f = Fixture::new().await;
    let don = f.post(DON, 3);
    let uhd = f.post(UHD, 4);
    f.vault.bind(release("d1", DON, &don, 49040, ""));
    f.sync.sync_once().await.unwrap();
    assert_eq!(dirs(&f.catalog), ["/Movies/The Bourne Legacy (2012)"]);

    // The same title is now spelled differently, and a better release comes
    // under that name: it replaces the file inside the existing folder.
    let mut renamed = release("u1", UHD, &uhd, 49040, "");
    renamed.title = "Bourne Legacy, The".into();
    renamed.year = 2013;
    f.vault.bind(renamed);
    let report = f.sync.sync_once().await.unwrap();
    assert_eq!(report.failed, 0, "{report:?}");
    assert_eq!(tree(&f.catalog), [(PLAIN.to_string(), uhd)]);
    assert_eq!(dirs(&f.catalog), ["/Movies/The Bourne Legacy (2012)"]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_release_with_no_id_does_not_add_a_duplicate_folder() {
    let f = Fixture::new().await;
    let don = f.post(DON, 3);
    let nordic = f.post(NORDIC, 1);
    f.vault.bind(release("d1", DON, &don, 49040, ""));
    f.sync.sync_once().await.unwrap();

    // The same film and year, with no external id at all.
    f.vault.bind(release("n1", NORDIC, &nordic, 0, ""));
    f.sync.sync_once().await.unwrap();
    assert_eq!(tree(&f.catalog), [(PLAIN.to_string(), don)]);
    assert_eq!(dirs(&f.catalog), ["/Movies/The Bourne Legacy (2012)"]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_id_less_folder_is_adopted_by_the_same_film_once_it_has_an_id() {
    let f = Fixture::new().await;
    let nordic = f.post(NORDIC, 1);
    let don = f.post(DON, 3);
    f.vault.bind(release("n1", NORDIC, &nordic, 0, ""));
    f.sync.sync_once().await.unwrap();
    assert_eq!(dirs(&f.catalog), ["/Movies/The Bourne Legacy (2012)"]);

    f.vault.bind(release("d1", DON, &don, 49040, ""));
    let report = f.sync.sync_once().await.unwrap();
    assert_eq!(report.failed, 0, "{report:?}");
    assert_eq!(tree(&f.catalog), [(PLAIN.to_string(), don)]);
    assert_eq!(dirs(&f.catalog), ["/Movies/The Bourne Legacy (2012)"]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_new_movie_with_no_year_waits_for_one() {
    let f = Fixture::new().await;
    let don = f.post(DON, 3);
    let nordic = f.post(NORDIC, 1);
    let mut yearless = release("d1", DON, &don, 49040, "");
    yearless.year = 0;
    f.vault.bind(yearless.clone());
    f.sync.sync_once().await.unwrap();
    assert!(tree(&f.catalog).is_empty(), "{:?}", tree(&f.catalog));

    // A second release of the title knows the year: both can be published,
    // as `Title (YYYY)`.
    f.vault.bind(release("n1", NORDIC, &nordic, 49040, ""));
    f.sync.sync_once().await.unwrap();
    assert_eq!(dirs(&f.catalog), ["/Movies/The Bourne Legacy (2012)"]);
    assert_eq!(tree(&f.catalog).len(), 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn old_duplicate_folders_are_retired_once_and_the_rest_left_alone() {
    let f = Fixture::new().await;
    let don = f.post(DON, 3);
    let nordic = f.post(NORDIC, 1);
    f.vault.bind(release("d1", DON, &don, 49040, ""));
    f.sync.sync_once().await.unwrap();

    // What an older syncer left: the same film again, as an id-less release
    // in `[movie title ...]`, and a yearless folder of another title.
    let mut dup = f.catalog.ready_slot("d1").unwrap().unwrap();
    dup.slot = "n1".into();
    dup.path = "/Movies/The Bourne Legacy (2012) [movie title the bourne legacy 2012]/\
         The Bourne Legacy (2012) [movie title the bourne legacy 2012].mkv"
        .into();
    dup.title_key = "movie:title:the bourne legacy:2012".into();
    dup.nzb_sha256 = don.clone();
    f.catalog.ready_bind(&dup, None).unwrap();
    let mut odd = f.catalog.ready_slot("d1").unwrap().unwrap();
    odd.slot = "o1".into();
    odd.path = "/Movies/Some Film 1080p/Some Film 1080p.mkv".into();
    odd.title_key = "movie:title:some film 1080p:0".into();
    f.catalog.ready_bind(&odd, None).unwrap();
    let _ = nordic;

    assert_eq!(
        nzbvfs_ready::retire_duplicate_folders(&f.catalog).unwrap(),
        1
    );
    assert_eq!(
        dirs(&f.catalog),
        [
            "/Movies/Some Film 1080p",
            "/Movies/The Bourne Legacy (2012)"
        ]
    );
    assert_eq!(
        nzbvfs_ready::retire_duplicate_folders(&f.catalog).unwrap(),
        0
    );
}

fn plain_episode(slot: &str, ep: i64, sha: &str, ids: bool) -> ReadyItem {
    let mut item = show_episode(slot, ep, sha);
    if !ids {
        item.tvdb_id = 0;
        item.tmdb_id = 0;
    }
    item
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_first_episode_with_ids_keeps_the_episodes_bound_without_them() {
    let f = Fixture::new().await;
    let mut want = Vec::new();
    for ep in 1..=3 {
        let sha = post_episode(&f.nntp, &f.vault, ep);
        f.vault
            .bind(plain_episode(&format!("e{ep}"), ep, &sha, false));
        want.push((episode_path("Game of Thrones", ep), sha));
    }
    f.sync.sync_once().await.unwrap();
    assert_eq!(tree(&f.catalog), want);

    // Episode 4 is the first to carry ids: it joins the show, and episodes
    // 1-3 stay where they are.
    let sha = post_episode(&f.nntp, &f.vault, 4);
    f.vault.bind(plain_episode("e4", 4, &sha, true));
    let report = f.sync.sync_once().await.unwrap();
    assert_eq!(report.failed, 0, "{report:?}");
    want.push((episode_path("Game of Thrones", 4), sha));
    assert_eq!(tree(&f.catalog), want);

    // A better release of episode 2 with ids replaces only episode 2.
    let sha = post_episode(&f.nntp, &f.vault, 12);
    f.vault.bind(plain_episode("e2b", 2, &sha, true));
    f.sync.sync_once().await.unwrap();
    assert_eq!(tree(&f.catalog).len(), 4, "{:?}", tree(&f.catalog));
    assert_eq!(dirs(&f.catalog), ["/TV/Game of Thrones/Season 01"]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_show_with_the_same_name_as_another_is_neither_held_back_nor_unbound() {
    let f = Fixture::new().await;
    let a = post_episode(&f.nntp, &f.vault, 1);
    let b = post_episode(&f.nntp, &f.vault, 2);
    f.vault.bind(plain_episode("a1", 1, &a, true));
    f.sync.sync_once().await.unwrap();
    // Another show of the same name, with no id: published beside it.
    f.vault.bind(plain_episode("b1", 1, &b, false));
    let report = f.sync.sync_once().await.unwrap();
    assert_eq!(report.failed, 0, "{report:?}");
    assert_eq!(tree(&f.catalog).len(), 2, "{:?}", tree(&f.catalog));
    assert!(f.catalog.ready_slot("b1").unwrap().is_some());

    // The start-up clean-up never unbinds a show on its name.
    assert_eq!(
        nzbvfs_ready::retire_duplicate_folders(&f.catalog).unwrap(),
        0
    );
    assert_eq!(tree(&f.catalog).len(), 2);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn only_the_tags_an_older_syncer_added_make_a_movie_folder_a_duplicate() {
    let f = Fixture::new().await;
    let don = f.post(DON, 3);
    f.vault.bind(release("d1", DON, &don, 49040, ""));
    f.sync.sync_once().await.unwrap();
    let mut other = f.catalog.ready_slot("d1").unwrap().unwrap();
    other.slot = "x1".into();
    other.title_key = "movie:title:the bourne legacy:2012".into();
    other.path = "/Movies/The Bourne Legacy (2012) [Directors Cut]/x.mkv".into();
    f.catalog.ready_bind(&other, None).unwrap();
    assert_eq!(
        nzbvfs_ready::retire_duplicate_folders(&f.catalog).unwrap(),
        0
    );
    assert!(f.catalog.ready_slot("x1").unwrap().is_some());
}

async fn merged_show(f: &Fixture) -> Vec<(String, String)> {
    let mut want = Vec::new();
    for ep in 1..=3 {
        let sha = post_episode(&f.nntp, &f.vault, ep);
        f.vault
            .bind(plain_episode(&format!("e{ep}"), ep, &sha, false));
        want.push((episode_path("Game of Thrones", ep), sha));
    }
    f.sync.sync_once().await.unwrap();
    let sha = post_episode(&f.nntp, &f.vault, 4);
    f.vault.bind(plain_episode("e4", 4, &sha, true));
    f.sync.sync_once().await.unwrap();
    want.push((episode_path("Game of Thrones", 4), sha));
    assert_eq!(tree(&f.catalog), want);
    want
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_episode_without_ids_joins_the_show_after_it_was_merged_into_its_id() {
    let f = Fixture::new().await;
    let mut want = merged_show(&f).await;
    let sha = post_episode(&f.nntp, &f.vault, 5);
    f.vault.bind(plain_episode("e5", 5, &sha, false));
    let report = f.sync.sync_once().await.unwrap();
    assert_eq!(report.failed, 0, "{report:?}");
    want.push((episode_path("Game of Thrones", 5), sha));
    assert_eq!(tree(&f.catalog), want);
    assert_eq!(dirs(&f.catalog), ["/TV/Game of Thrones/Season 01"]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_upgrade_without_ids_replaces_its_episode_in_the_same_folder() {
    let f = Fixture::new().await;
    let mut want = merged_show(&f).await;
    let sha = post_episode(&f.nntp, &f.vault, 21);
    let mut better = plain_episode("e1b", 1, &sha, false);
    better.release_name = "Game.of.Thrones.S01E01.2160p.UHD.BluRay.REMUX-GRP".into();
    f.vault.bind(better);
    f.sync.sync_once().await.unwrap();
    want[0].1 = sha;
    assert_eq!(tree(&f.catalog), want);
    assert_eq!(dirs(&f.catalog), ["/TV/Game of Thrones/Season 01"]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_yearless_movie_without_ids_is_held_back_even_when_its_name_is_taken() {
    let f = Fixture::new().await;
    let don = f.post(DON, 3);
    let nordic = f.post(NORDIC, 1);
    f.vault.bind(release("d1", DON, &don, 49040, ""));
    f.sync.sync_once().await.unwrap();
    // A yearless folder an older syncer published, held by an id-keyed title.
    let mut old = f.catalog.ready_slot("d1").unwrap().unwrap();
    old.slot = "o1".into();
    old.title_key = "movie:tmdb:1".into();
    old.path = "/Movies/Heat/Heat.mkv".into();
    f.catalog.ready_bind(&old, None).unwrap();

    let mut yearless = release("n1", NORDIC, &nordic, 0, "");
    yearless.title = "Heat".into();
    yearless.year = 0;
    f.vault.bind(yearless);
    f.sync.sync_once().await.unwrap();
    assert!(f.catalog.ready_slot("n1").unwrap().is_none());
    assert_eq!(
        dirs(&f.catalog),
        ["/Movies/Heat", "/Movies/The Bourne Legacy (2012)"]
    );
}

/// Episode `ep` carrying only the ids given (`0` / `""` for none).
fn episode_with(slot: &str, ep: i64, sha: &str, tvdb: i64, tmdb: i64, imdb: &str) -> ReadyItem {
    let mut item = show_episode(slot, ep, sha);
    item.tvdb_id = tvdb;
    item.tmdb_id = tmdb;
    item.imdb_id = imdb.into();
    item
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_episode_without_ids_follows_the_show_through_a_later_id_link() {
    let f = Fixture::new().await;
    let mut want = Vec::new();
    for ep in 1..=3 {
        let sha = post_episode(&f.nntp, &f.vault, ep);
        f.vault
            .bind(episode_with(&format!("e{ep}"), ep, &sha, 0, 0, ""));
        want.push((episode_path("Game of Thrones", ep), sha));
    }
    f.sync.sync_once().await.unwrap();
    // The show merges into its tmdb id ...
    let sha = post_episode(&f.nntp, &f.vault, 4);
    f.vault.bind(episode_with("e4", 4, &sha, 0, 1399, ""));
    f.sync.sync_once().await.unwrap();
    want.push((episode_path("Game of Thrones", 4), sha));
    // ... and a later release links that tmdb id to a tvdb id.
    let sha = post_episode(&f.nntp, &f.vault, 5);
    f.vault.bind(episode_with("e5", 5, &sha, 121361, 1399, ""));
    f.sync.sync_once().await.unwrap();
    want.push((episode_path("Game of Thrones", 5), sha));
    // An episode with no ids still joins the one folder.
    let sha = post_episode(&f.nntp, &f.vault, 6);
    f.vault.bind(episode_with("e6", 6, &sha, 0, 0, ""));
    let report = f.sync.sync_once().await.unwrap();
    assert_eq!(report.failed, 0, "{report:?}");
    want.push((episode_path("Game of Thrones", 6), sha));
    assert_eq!(tree(&f.catalog), want);
    assert_eq!(dirs(&f.catalog), ["/TV/Game of Thrones/Season 01"]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_id_less_episode_stored_in_the_pass_that_merges_its_show_joins_the_folder() {
    let f = Fixture::new().await;
    let mut want = Vec::new();
    for ep in 1..=3 {
        let sha = post_episode(&f.nntp, &f.vault, ep);
        f.vault
            .bind(episode_with(&format!("e{ep}"), ep, &sha, 0, 0, ""));
        want.push((episode_path("Game of Thrones", ep), sha));
    }
    f.sync.sync_once().await.unwrap();
    // One pass brings the first episode with an imdb id (its key sorts before
    // the title-only key) and another with no ids.
    let sha4 = post_episode(&f.nntp, &f.vault, 4);
    f.vault
        .bind(episode_with("e4", 4, &sha4, 0, 0, "tt0944947"));
    let sha5 = post_episode(&f.nntp, &f.vault, 5);
    f.vault.bind(episode_with("e5", 5, &sha5, 0, 0, ""));
    let report = f.sync.sync_once().await.unwrap();
    assert_eq!(report.failed, 0, "{report:?}");
    want.push((episode_path("Game of Thrones", 4), sha4));
    want.push((episode_path("Game of Thrones", 5), sha5));
    assert_eq!(tree(&f.catalog), want);
    assert_eq!(dirs(&f.catalog), ["/TV/Game of Thrones/Season 01"]);
}

/// WI-6419: titles are opened and elected a chunk at a time; every title of a
/// page longer than a chunk is bound.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn more_titles_than_a_chunk_are_all_bound() {
    let f = Fixture::new().await;
    for n in 1..=5 {
        let sha = f.post(&format!("Film{n}"), n);
        let slot = format!("s{n}");
        let mut item = release(&slot, "Film.2012.1080p", &sha, 1000 + n as i64, "");
        item.title = format!("Film {n}");
        f.vault.bind(item);
    }
    let report = f.sync.sync_once().await.unwrap();
    assert_eq!(report.bound, 5, "{report:?}");
    assert_eq!(tree(&f.catalog).len(), 5);
}

// ----- a folder outlives its bindings (GH-169) -------------------------------------------

/// The Bourne Legacy under another spelling and year, as another release of it
/// may carry in the feed.
fn respelled(slot: &str, name: &str, sha: &str, tmdb: i64, imdb: &str) -> ReadyItem {
    let mut item = release(slot, name, sha, tmdb, imdb);
    item.title = "Bourne Legacy, The".into();
    item.year = 2013;
    item
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_title_that_left_the_feed_returns_to_the_folder_it_had() {
    let f = Fixture::new().await;
    let don = f.post(DON, 3);
    let uhd = f.post(UHD, 4);
    f.vault.bind(release("d1", DON, &don, 49040, ""));
    f.sync.sync_once().await.unwrap();
    f.vault.unbind("d1");
    f.sync.sync_once().await.unwrap();
    assert!(tree(&f.catalog).is_empty(), "{:?}", tree(&f.catalog));

    f.vault.bind(respelled("u1", UHD, &uhd, 49040, ""));
    f.sync.sync_once().await.unwrap();
    assert_eq!(tree(&f.catalog), [(PLAIN.to_string(), uhd)]);
}

/// Seen live on 2026-12-28 ("Sobibor, ..." became "Sobibór, ..."): one page
/// removes the imdb-only release and adds one with both ids, so the title is
/// re-keyed and its old binding goes before the new one is placed.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_release_swapped_for_one_with_a_better_id_in_one_page_keeps_the_folder() {
    let f = Fixture::new().await;
    let don = f.post(DON, 3);
    let uhd = f.post(UHD, 4);
    f.vault.bind(release("d1", DON, &don, 0, "tt1194173"));
    f.sync.sync_once().await.unwrap();
    assert_eq!(tree(&f.catalog), [(PLAIN.to_string(), don)]);

    f.vault.unbind("d1");
    f.vault.bind(respelled("u1", UHD, &uhd, 49040, "tt1194173"));
    f.sync.sync_once().await.unwrap();
    assert_eq!(tree(&f.catalog), [(PLAIN.to_string(), uhd)]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_show_that_left_the_feed_returns_to_the_folder_it_had() {
    let f = Fixture::new().await;
    let first = post_episode(&f.nntp, &f.vault, 1);
    f.vault.bind(plain_episode("e1", 1, &first, true));
    f.sync.sync_once().await.unwrap();
    f.vault.unbind("e1");
    f.sync.sync_once().await.unwrap();
    assert!(tree(&f.catalog).is_empty());

    let second = post_episode(&f.nntp, &f.vault, 2);
    let mut item = plain_episode("e2", 2, &second, true);
    item.title = "game of thrones".into();
    f.vault.bind(item);
    f.sync.sync_once().await.unwrap();
    assert_eq!(
        tree(&f.catalog),
        [(episode_path("Game of Thrones", 2), second)]
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_folder_another_title_took_meanwhile_is_not_shared() {
    let f = Fixture::new().await;
    let don = f.post(DON, 3);
    let uhd = f.post(UHD, 4);
    f.vault.bind(release("d1", DON, &don, 49040, ""));
    f.sync.sync_once().await.unwrap();
    f.vault.unbind("d1");
    f.vault.bind(release("x1", DON, &don, 777, ""));
    f.sync.sync_once().await.unwrap();
    assert_eq!(tree(&f.catalog), [(PLAIN.to_string(), don.clone())]);

    f.vault.bind(respelled("u1", UHD, &uhd, 49040, ""));
    f.sync.sync_once().await.unwrap();
    assert_eq!(
        tree(&f.catalog),
        [
            (
                "/Movies/Bourne Legacy, The (2013)/Bourne Legacy, The (2013).mkv".to_string(),
                uhd
            ),
            (PLAIN.to_string(), don),
        ]
    );
}

/// The folders older syncers left (no year, or tagged for a title with no id)
/// are not brought back once their title is gone.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_yearless_or_tagged_duplicate_folder_is_not_revived() {
    let f = Fixture::new().await;
    let don = f.post(DON, 3);
    let nordic = f.post(NORDIC, 1);
    let uhd = f.post(UHD, 4);
    f.vault.bind(release("d1", DON, &don, 49040, ""));
    f.sync.sync_once().await.unwrap();

    let mut old = f.catalog.ready_slot("d1").unwrap().unwrap();
    old.slot = "o1".into();
    old.title_key = "movie:tmdb:1".into();
    old.path = "/Movies/Heat/Heat.mkv".into();
    f.catalog.ready_bind(&old, None).unwrap();
    f.catalog.ready_unbind("o1").unwrap();
    old.slot = "o2".into();
    old.title_key = "movie:title:the bourne legacy:2012".into();
    let tagged = "The Bourne Legacy (2012) [movie title the bourne legacy 2012]";
    old.path = format!("/Movies/{tagged}/{tagged}.mkv");
    f.catalog.ready_bind(&old, None).unwrap();
    f.catalog.ready_unbind("o2").unwrap();

    let mut heat = release("h1", UHD, &uhd, 1, "");
    heat.title = "Heat".into();
    heat.year = 1995;
    f.vault.bind(heat);
    f.vault.bind(release("n1", NORDIC, &nordic, 0, ""));
    f.sync.sync_once().await.unwrap();
    assert_eq!(
        dirs(&f.catalog),
        ["/Movies/Heat (1995)", "/Movies/The Bourne Legacy (2012)"]
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn adopting_an_id_less_movie_folder_keeps_its_spelling() {
    let f = Fixture::new().await;
    let nordic = f.post(NORDIC, 1);
    let don = f.post(DON, 3);
    let mut lower = release("n1", NORDIC, &nordic, 0, "");
    lower.title = "the bourne legacy".into();
    f.vault.bind(lower);
    f.sync.sync_once().await.unwrap();
    f.vault.bind(release("d1", DON, &don, 49040, ""));
    f.sync.sync_once().await.unwrap();
    let dir = "/Movies/the bourne legacy (2012)";
    assert_eq!(
        tree(&f.catalog),
        [(format!("{dir}/the bourne legacy (2012).mkv"), don)]
    );
}

/// Two folders of one show ("Below Deck", "below deck") were seen live.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn adopting_an_id_less_show_folder_keeps_the_show_in_it() {
    let f = Fixture::new().await;
    for ep in 1..=2 {
        let sha = post_episode(&f.nntp, &f.vault, ep);
        let mut item = plain_episode(&format!("e{ep}"), ep, &sha, false);
        item.title = "game of thrones".into();
        f.vault.bind(item);
    }
    f.sync.sync_once().await.unwrap();
    let sha = post_episode(&f.nntp, &f.vault, 3);
    f.vault.bind(plain_episode("e3", 3, &sha, true));
    f.sync.sync_once().await.unwrap();
    assert_eq!(tree(&f.catalog).len(), 3);
    assert_eq!(dirs(&f.catalog), ["/TV/game of thrones/Season 01"]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_id_less_movie_swapped_for_one_with_an_id_in_one_page_keeps_the_folder() {
    let f = Fixture::new().await;
    let nordic = f.post(NORDIC, 1);
    let don = f.post(DON, 3);
    f.vault.bind(release("n1", NORDIC, &nordic, 0, ""));
    f.sync.sync_once().await.unwrap();
    f.vault.unbind("n1");
    let mut with_id = release("d1", DON, &don, 49040, "");
    with_id.title = "The Bourne: legacy".into();
    f.vault.bind(with_id);
    f.sync.sync_once().await.unwrap();
    assert_eq!(tree(&f.catalog), [(PLAIN.to_string(), don)]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_pruned_garbage_folder_is_not_revived() {
    let f = Fixture::new().await;
    let don = f.post(DON, 3);
    f.vault.bind(release("d1", DON, &don, 49040, ""));
    f.sync.sync_once().await.unwrap();
    let mut old = f.catalog.ready_slot("d1").unwrap().unwrap();
    old.slot = "o1".into();
    old.title_key = plain_key();
    let bad = "Bcccvczxqwrtplk";
    old.path = format!("/TV/{bad}/Season 01/{bad} - S01E09.mkv");
    f.catalog.ready_bind(&old, None).unwrap();
    assert_eq!(f.sync.prune_bad_names().unwrap(), 1);

    let sha = post_episode(&f.nntp, &f.vault, 1);
    f.vault.bind(plain_episode("e1", 1, &sha, true));
    f.sync.sync_once().await.unwrap();
    assert!(dirs(&f.catalog).contains(&"/TV/Game of Thrones/Season 01".to_string()));
}

/// The key of [`plain_episode`]'s show when it carries ids.
fn plain_key() -> String {
    nzbvfs_ready::paths::title_slot_key(
        &plain_episode("k", 1, "", true),
        &nzbvfs_ready::paths::IdLinks::new(),
    )
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_tagged_folder_of_an_id_less_title_is_not_revived_by_a_release_with_an_id() {
    let f = Fixture::new().await;
    let don = f.post(DON, 3);
    let uhd = f.post(UHD, 4);
    f.vault.bind(release("d1", DON, &don, 49040, ""));
    f.sync.sync_once().await.unwrap();
    let mut old = f.catalog.ready_slot("d1").unwrap().unwrap();
    old.slot = "o1".into();
    old.title_key = "movie:title:the bourne legacy:2012".into();
    let tagged = "The Bourne Legacy (2012) [movie title the bourne legacy 2012]";
    old.path = format!("/Movies/{tagged}/{tagged}.mkv");
    f.catalog.ready_bind(&old, None).unwrap();
    f.catalog.ready_unbind("o1").unwrap();
    f.vault.unbind("d1");
    f.sync.sync_once().await.unwrap();

    f.vault.bind(release("u1", UHD, &uhd, 0, "tt1194173"));
    f.sync.sync_once().await.unwrap();
    assert_eq!(tree(&f.catalog), [(PLAIN.to_string(), uhd)]);
}
