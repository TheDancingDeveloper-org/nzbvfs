//! ED-1 done-when 1–4: full and delta sync, restart resume, exact-size
//! publish, unrecoverable feedback, atomic rebind with an open reader, and an
//! obfuscated posting with PAR2. A fake nzbvault, the mock NNTP fixture.

mod common;

use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;

use common::*;
use nzbvfs_catalog::Catalog;
use nzbvfs_http::{CatalogLibrary, Kind, Library};
use nzbvfs_ready::{ReadyApi, ReadySync, SyncConfig};

fn config(page_limit: usize) -> SyncConfig {
    SyncConfig {
        page_limit,
        open_concurrency: 2,
        intake_concurrency: 4,
        retry_after: Duration::ZERO,
        check_intake: false,
        ..SyncConfig::default()
    }
}

fn library(
    catalog: &Catalog,
    engine: &Arc<nzbvfs_engine::Engine<nzbvfs_article::AtlasArticleSource>>,
) -> CatalogLibrary<nzbvfs_article::AtlasArticleSource> {
    CatalogLibrary::new(
        catalog.clone(),
        engine.clone(),
        tokio::runtime::Handle::current(),
    )
}

const HEAT: &str = "/ready/Movies/Heat (1995)/Heat (1995).mkv";

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_full_sync_pages_ready_and_publishes_exact_sizes_at_slot_paths() {
    let nntp = Nntp::start().await;
    let tmp = tempfile::tempdir().unwrap();
    let vault = Vault::new();

    let heat = media_bytes(70 * 1024 + 3, 1);
    let (nzb, _) = post(&nntp.store, &[("Heat.1995.1080p.mkv".into(), heat.clone())]);
    let heat_sha = vault.add_nzb(nzb);
    vault.bind(movie(
        "m1",
        "Heat",
        1995,
        &heat_sha,
        "Heat.1995.1080p.mkv",
        heat.len(),
    ));

    let ep = media_bytes(50 * 1024 + 11, 2);
    let (nzb, _) = post(&nntp.store, &[("Show.S02E07.mkv".into(), ep.clone())]);
    let ep_sha = vault.add_nzb(nzb);
    vault.bind(episode("t1", "The Office: US", 2, 7, &ep_sha, ep.len()));

    // A RAR5 set whose advertised size is wrong: the tree serves the member's.
    let rar = media_bytes(90 * 1024 + 5, 3);
    let volumes = nzbvfs_fixture::rar::rar5_volumes("Alien.1979.mkv", &rar, 3);
    let files: Vec<(String, Vec<u8>)> = volumes
        .into_iter()
        .enumerate()
        .map(|(i, v)| (format!("Alien.1979.part{}.rar", i + 1), v))
        .collect();
    let (nzb, _) = post(&nntp.store, &files);
    let alien_sha = vault.add_nzb(nzb);
    vault.bind(movie("m2", "Alien", 1979, &alien_sha, "Alien.1979.mkv", 12));

    let engine = nntp.engine();
    let catalog = Catalog::open(tmp.path().join("c.sqlite")).unwrap();
    let api: Arc<dyn ReadyApi> = vault.clone();
    let sync = ReadySync::new(catalog.clone(), engine.clone(), api, config(2));

    let report = sync.sync_once().await.unwrap();
    assert!(report.full);
    assert_eq!(report.bound, 3, "{report:?}");
    assert_eq!(report.opened, 3);
    assert!(
        vault.lists.load(Ordering::SeqCst) >= 2,
        "paged at 2 per page"
    );
    assert_eq!(catalog.ready_seq().unwrap(), Some(3));

    let lib = library(&catalog, &engine);
    let root = lib.list("/").await.unwrap().unwrap();
    assert!(
        root.iter()
            .any(|e| e.name == "ready" && e.kind == Kind::Dir)
    );
    let ready = lib.list("/ready").await.unwrap().unwrap();
    let names: Vec<&str> = ready.iter().map(|e| e.name.as_str()).collect();
    assert_eq!(names, ["Movies", "TV"]);

    for (path, data) in [
        (HEAT, &heat),
        (
            "/ready/TV/The Office US/Season 02/The Office US - S02E07.mkv",
            &ep,
        ),
        ("/ready/Movies/Alien (1979)/Alien (1979).mkv", &rar),
    ] {
        let stat = lib.stat(path).await.unwrap().expect(path);
        assert_eq!(stat.size, data.len() as u64, "{path}: exact size");
        assert_eq!(stat.mtime, 1_700_000_000);
        assert_eq!(&read_path(&lib, path).await, data, "{path}: bytes");
    }

    // Nothing changed: a delta pass opens nothing; a full pass re-reads no
    // page whose ETag still matches.
    let fetches = vault.fetches.load(Ordering::SeqCst);
    let report = sync.sync_once().await.unwrap();
    assert!(!report.full);
    assert_eq!(report.bound + report.unbound, 0);
    let report = sync.full_sync().await.unwrap();
    assert_eq!(report.bound + report.unbound, 0, "{report:?}");
    assert!(
        vault.not_modified.load(Ordering::SeqCst) >= 1,
        "ETag reused"
    );
    assert_eq!(vault.fetches.load(Ordering::SeqCst), fetches);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn delta_sync_follows_changes_and_a_restart_resumes_from_the_stored_seq() {
    let nntp = Nntp::start().await;
    let tmp = tempfile::tempdir().unwrap();
    let db = tmp.path().join("c.sqlite");
    let vault = Vault::new();

    let one = media_bytes(40 * 1024, 4);
    let (nzb, _) = post(&nntp.store, &[("One.mkv".into(), one.clone())]);
    let one_sha = vault.add_nzb(nzb);
    vault.bind(movie("m1", "One", 2001, &one_sha, "One.mkv", one.len()));

    {
        let engine = nntp.engine();
        let catalog = Catalog::open(&db).unwrap();
        let api: Arc<dyn ReadyApi> = vault.clone();
        let sync = ReadySync::new(catalog.clone(), engine, api, config(500));
        assert!(sync.sync_once().await.unwrap().full);

        // A new slot, a rebind and an unbind arrive as changes.
        let two = media_bytes(30 * 1024 + 9, 5);
        let (nzb, _) = post(&nntp.store, &[("Two.mkv".into(), two.clone())]);
        let two_sha = vault.add_nzb(nzb);
        vault.bind(movie("m2", "Two", 2002, &two_sha, "Two.mkv", two.len()));
        vault.bind(movie("m3", "Three", 2003, &one_sha, "One.mkv", one.len()));
        vault.unbind("m1");
        let report = sync.sync_once().await.unwrap();
        assert!(!report.full, "{report:?}");
        assert_eq!((report.bound, report.unbound), (2, 1), "{report:?}");
        assert_eq!(report.opened, 1, "m3 reuses the stored NZB of m1");
        assert_eq!(catalog.ready_seq().unwrap(), Some(4));
        assert!(catalog.ready_slot("m1").unwrap().is_none());
    }

    // Restart: a new engine and catalogue handle over the same file. The
    // stored seq means no full sync; an NZB already stored opens from its
    // layout, without a fetch.
    let lists = vault.lists.load(Ordering::SeqCst);
    let fetches = vault.fetches.load(Ordering::SeqCst);
    let m3 = vault.items.lock().unwrap()[1].clone();
    vault.bind(movie(
        "m4",
        "Four",
        2004,
        &m3.nzb_sha256,
        "One.mkv",
        one.len(),
    ));

    let engine = nntp.engine();
    let catalog = Catalog::open(&db).unwrap();
    let api: Arc<dyn ReadyApi> = vault.clone();
    let sync = ReadySync::new(catalog.clone(), engine.clone(), api, config(500));
    let report = sync.sync_once().await.unwrap();
    assert!(!report.full);
    assert_eq!((report.bound, report.opened), (1, 0), "{report:?}");
    assert_eq!(vault.lists.load(Ordering::SeqCst), lists, "no full re-sync");
    assert_eq!(vault.fetches.load(Ordering::SeqCst), fetches, "no re-fetch");
    assert_eq!(catalog.ready_seq().unwrap(), Some(5));

    let lib = library(&catalog, &engine);
    assert_eq!(
        read_path(&lib, "/ready/Movies/Four (2004)/Four (2004).mkv").await,
        one
    );
    assert!(lib.stat(HEAT).await.unwrap().is_none());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_unrecoverable_nzb_is_not_published_and_is_reported() {
    let nntp = Nntp::start().await;
    let vault = Vault::new();
    let data = media_bytes(100 * 1024, 6);
    let (nzb, posted) = post(&nntp.store, &[("Broken.mkv".into(), data.clone())]);
    // No PAR2, and a middle article gone: nothing can rebuild it.
    let gone = posted[0].articles[3].message_id.clone();
    nntp.store.remove(&gone).unwrap();
    let sha = vault.add_nzb(nzb);
    vault.bind(movie("m1", "Broken", 2010, &sha, "Broken.mkv", data.len()));

    let catalog = Catalog::open_in_memory().unwrap();
    let api: Arc<dyn ReadyApi> = vault.clone();
    let checked = SyncConfig {
        check_intake: true,
        ..config(500)
    };
    let sync = ReadySync::new(catalog.clone(), nntp.engine(), api, checked);
    let report = sync.sync_once().await.unwrap();
    assert_eq!((report.bound, report.failed), (0, 1), "{report:?}");
    assert!(catalog.ready_slots().unwrap().is_empty());
    let feedback = vault.feedback.lock().unwrap().clone();
    assert_eq!(feedback.len(), 1);
    assert_eq!(feedback[0].release_id, "rel-m1");
    assert_eq!(feedback[0].nzb_sha256, sha);
    assert_eq!(feedback[0].reason, "health");
    assert_eq!(feedback[0].planner, "nzbvfs");

    // Remembered: a full resync does not open it again.
    let fetches = vault.fetches.load(Ordering::SeqCst);
    sync.full_sync().await.unwrap();
    assert_eq!(vault.fetches.load(Ordering::SeqCst), fetches);
    assert_eq!(vault.feedback.lock().unwrap().len(), 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn by_default_a_ready_open_skips_the_intake_stat_pass() {
    let nntp = Nntp::start().await;
    let vault = Vault::new();
    let data = media_bytes(100 * 1024, 6);
    let (nzb, posted) = post(&nntp.store, &[("Gap.mkv".into(), data.clone())]);
    // A middle article gone: the intake check would refuse it, but the
    // default ready open does not STAT (nzbvault already verified it).
    nntp.store
        .remove(&posted[0].articles[3].message_id)
        .unwrap();
    let sha = vault.add_nzb(nzb);
    vault.bind(movie("m1", "Gap", 2010, &sha, "Gap.mkv", data.len()));

    let catalog = Catalog::open_in_memory().unwrap();
    let api: Arc<dyn ReadyApi> = vault.clone();
    assert!(!SyncConfig::default().check_intake);
    assert_eq!(SyncConfig::default().open_concurrency, 8);
    let sync = ReadySync::new(catalog.clone(), nntp.engine(), api, config(500));
    let report = sync.sync_once().await.unwrap();
    assert_eq!((report.bound, report.failed), (1, 0), "{report:?}");
    assert!(catalog.ready_slot("m1").unwrap().is_some());
    assert!(vault.feedback.lock().unwrap().is_empty());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_transient_failure_is_retried_and_a_gone_seq_resyncs() {
    let nntp = Nntp::start().await;
    let vault = Vault::new();
    let data = media_bytes(20 * 1024, 7);
    let (nzb, _) = post(&nntp.store, &[("Retry.mkv".into(), data.clone())]);
    let sha = vault.add_nzb(nzb);
    vault.bind(movie("m1", "Retry", 2011, &sha, "Retry.mkv", data.len()));
    vault.fail_fetches.store(1, Ordering::SeqCst);

    let catalog = Catalog::open_in_memory().unwrap();
    let api: Arc<dyn ReadyApi> = vault.clone();
    let sync = ReadySync::new(catalog.clone(), nntp.engine(), api, config(500));
    let report = sync.sync_once().await.unwrap();
    // The first try fails; the retry pass in the same sync (retry_after 0)
    // publishes it.
    assert_eq!(report.retry, 1, "{report:?}");
    assert_eq!(report.bound, 1, "{report:?}");
    assert!(catalog.ready_slot("m1").unwrap().is_some());
    assert!(catalog.ready_failure("m1").unwrap().is_none());

    // A stale slot in the catalogue and a seq nzbvault no longer keeps: the
    // 410 answer forces a full sync, which drops what /ready does not list.
    vault.unbind("m1");
    vault.gone_below.store(i64::MAX, Ordering::SeqCst);
    let report = sync.sync_once().await.unwrap();
    assert!(report.full, "{report:?}");
    assert_eq!(report.unbound, 1);
    assert!(catalog.ready_slots().unwrap().is_empty());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_rebind_swaps_the_path_but_an_open_reader_keeps_the_old_member() {
    let nntp = Nntp::start().await;
    let vault = Vault::new();
    let old = media_bytes(60 * 1024 + 1, 8);
    let new = media_bytes(45 * 1024 + 77, 9);
    let (nzb, _) = post(&nntp.store, &[("Heat.old.mkv".into(), old.clone())]);
    let old_sha = vault.add_nzb(nzb);
    let (nzb, _) = post(&nntp.store, &[("Heat.new.mkv".into(), new.clone())]);
    let new_sha = vault.add_nzb(nzb);
    vault.bind(movie(
        "m1",
        "Heat",
        1995,
        &old_sha,
        "Heat.old.mkv",
        old.len(),
    ));

    let engine = nntp.engine();
    let catalog = Catalog::open_in_memory().unwrap();
    let api: Arc<dyn ReadyApi> = vault.clone();
    let sync = ReadySync::new(catalog.clone(), engine.clone(), api, config(500));
    sync.sync_once().await.unwrap();

    let lib = library(&catalog, &engine).with_ready_grace(Duration::from_millis(400));
    let reader = lib.open(HEAT).await.unwrap().unwrap();
    let mut head = vec![0u8; 1000];
    assert_eq!(reader.read_at(0, &mut head).await.unwrap(), 1000);
    assert_eq!(head, old[..1000]);

    // nzbvault rebinds the slot to another NZB while the file is open.
    vault.bind(movie(
        "m1",
        "Heat",
        1995,
        &new_sha,
        "Heat.new.mkv",
        new.len(),
    ));
    let report = sync.sync_once().await.unwrap();
    assert_eq!(report.bound, 1, "{report:?}");
    assert_eq!(
        catalog.ready_slot("m1").unwrap().unwrap().nzb_sha256,
        new_sha
    );

    // The open reader still reads the old member to its end, and so does a
    // request that opens the path while it is in use (rclone's next range).
    assert_eq!(reader.size(), old.len() as u64);
    assert_eq!(read_all(reader.as_ref()).await, old);
    assert_eq!(
        lib.stat(HEAT).await.unwrap().unwrap().size,
        old.len() as u64
    );
    assert_eq!(read_path(&lib, HEAT).await, old);
    drop(reader);

    // Still within the grace after the last close: still the old one.
    assert_eq!(
        lib.stat(HEAT).await.unwrap().unwrap().size,
        old.len() as u64
    );
    // Idle past the grace: the path serves the new binding, whole.
    tokio::time::sleep(Duration::from_millis(600)).await;
    assert_eq!(
        lib.stat(HEAT).await.unwrap().unwrap().size,
        new.len() as u64
    );
    assert_eq!(read_path(&lib, HEAT).await, new);
    let listed = lib
        .list("/ready/Movies/Heat (1995)")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(listed[0].size, new.len() as u64);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_obfuscated_posting_with_par2_resolves_to_the_inner_file() {
    let nntp = Nntp::start().await;
    let tmp = tempfile::tempdir().unwrap();
    let vault = Vault::new();
    const INNER: &str = "Arrival.2016.1080p.BluRay.x264.mkv";
    let data = media_bytes(150 * 1024 + 321, 10);

    // RAR5 volumes under their real names, a PAR2 set over them, then the
    // whole posting renamed to random stems (NZB order gives volume order).
    let volumes: Vec<(String, Vec<u8>)> = nzbvfs_fixture::rar::rar5_volumes(INNER, &data, 4)
        .into_iter()
        .enumerate()
        .map(|(i, v)| (format!("Arrival.2016.part{}.rar", i + 1), v))
        .collect();
    let par2 = par2_for(tmp.path(), "Arrival.2016", &volumes);
    assert!(par2.len() >= 2, "an index and a recovery volume");
    let obfuscate = |i: usize, ext: &str| {
        format!(
            "{:032x}{ext}",
            0x5EED_u128
                .wrapping_mul(i as u128 + 3)
                .wrapping_mul(0x9E37_79B9_7F4A)
        )
    };
    let mut posting: Vec<(String, Vec<u8>)> = volumes
        .iter()
        .enumerate()
        .map(|(i, (_, bytes))| (obfuscate(i, ""), bytes.clone()))
        .collect();
    posting.extend(
        par2.iter()
            .enumerate()
            .map(|(i, (_, bytes))| (obfuscate(100 + i, ".par2"), bytes.clone())),
    );
    let (nzb, _) = post(&nntp.store, &posting);
    let sha = vault.add_nzb(nzb);
    vault.bind(movie("m1", "Arrival", 2016, &sha, INNER, data.len()));

    let engine = nntp.engine();
    let catalog = Catalog::open_in_memory().unwrap();
    let api: Arc<dyn ReadyApi> = vault.clone();
    let sync = ReadySync::new(catalog.clone(), engine.clone(), api, config(500));
    let report = sync.sync_once().await.unwrap();
    assert_eq!(
        report.bound,
        1,
        "{report:?} {:?}",
        catalog.ready_failure("m1").unwrap()
    );

    let path = "/ready/Movies/Arrival (2016)/Arrival (2016).mkv";
    let lib = library(&catalog, &engine);
    assert_eq!(
        lib.stat(path).await.unwrap().unwrap().size,
        data.len() as u64
    );
    assert_eq!(read_path(&lib, path).await, data);
    let (layout, _) = catalog.ready_nzb_layout(&sha).unwrap().unwrap();
    let bound = catalog.ready_slot("m1").unwrap().unwrap();
    assert_eq!(layout.members[bound.member_index as usize].name, INNER);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn two_titles_with_one_name_get_distinct_directories() {
    let nntp = Nntp::start().await;
    let vault = Vault::new();
    let a = media_bytes(10 * 1024, 11);
    let b = media_bytes(12 * 1024, 12);
    let (nzb, _) = post(&nntp.store, &[("A.mkv".into(), a.clone())]);
    let a_sha = vault.add_nzb(nzb);
    let (nzb, _) = post(&nntp.store, &[("B.mkv".into(), b.clone())]);
    let b_sha = vault.add_nzb(nzb);
    vault.bind(movie("m1", "Heat", 1995, &a_sha, "A.mkv", a.len()));
    let mut other = movie("m2", "HEAT", 1995, &b_sha, "B.mkv", b.len());
    other.tmdb_id = 555;
    vault.bind(other);

    let engine = nntp.engine();
    let catalog = Catalog::open_in_memory().unwrap();
    let api: Arc<dyn ReadyApi> = vault.clone();
    let sync = ReadySync::new(catalog.clone(), engine.clone(), api, config(500));
    let report = sync.sync_once().await.unwrap();
    assert_eq!(report.bound, 2, "{report:?}");
    let lib = library(&catalog, &engine);
    assert_eq!(read_path(&lib, HEAT).await, a);
    assert_eq!(
        read_path(
            &lib,
            "/ready/Movies/HEAT (1995) [tmdb-555]/HEAT (1995) [tmdb-555].mkv"
        )
        .await,
        b
    );
}

async fn http(addr: std::net::SocketAddr, request: &str) -> (u16, Vec<u8>) {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let mut stream = tokio::net::TcpStream::connect(addr).await.unwrap();
    stream.write_all(request.as_bytes()).await.unwrap();
    let mut raw = Vec::new();
    stream.read_to_end(&mut raw).await.unwrap();
    let at = raw.windows(4).position(|w| w == b"\r\n\r\n").unwrap();
    let head = String::from_utf8_lossy(&raw[..at]).into_owned();
    let status = head.split_whitespace().nth(1).unwrap().parse().unwrap();
    (status, raw[at + 4..].to_vec())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_ready_tree_is_served_over_webdav() {
    let nntp = Nntp::start().await;
    let vault = Vault::new();
    let data = media_bytes(80 * 1024 + 9, 13);
    let (nzb, _) = post(&nntp.store, &[("Heat.mkv".into(), data.clone())]);
    let sha = vault.add_nzb(nzb);
    vault.bind(movie("m1", "Heat", 1995, &sha, "Heat.mkv", data.len()));

    let engine = nntp.engine();
    let catalog = Catalog::open_in_memory().unwrap();
    let api: Arc<dyn ReadyApi> = vault.clone();
    ReadySync::new(catalog.clone(), engine.clone(), api, config(500))
        .sync_once()
        .await
        .unwrap();

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(nzbvfs_http::serve(
        listener,
        Arc::new(library(&catalog, &engine)),
        nzbvfs_http::HttpConfig::default(),
    ));

    let (status, body) = http(
        addr,
        "PROPFIND /ready/Movies/Heat%20(1995)/ HTTP/1.1\r\nHost: t\r\nDepth: 1\r\nConnection: close\r\n\r\n",
    )
    .await;
    let xml = String::from_utf8_lossy(&body);
    assert_eq!(status, 207, "{xml}");
    assert!(
        xml.contains("Heat%20(1995).mkv") || xml.contains("Heat (1995).mkv"),
        "{xml}"
    );
    assert!(
        xml.contains(&format!(
            "<D:getcontentlength>{}</D:getcontentlength>",
            data.len()
        )),
        "{xml}"
    );

    let (status, body) = http(
        addr,
        "GET /ready/Movies/Heat%20(1995)/Heat%20(1995).mkv HTTP/1.1\r\nHost: t\r\nRange: bytes=1000-50999\r\nConnection: close\r\n\r\n",
    )
    .await;
    assert_eq!(status, 206);
    assert_eq!(body, data[1000..51000]);
}

/// WI-6419: a page is opened and bound a chunk at a time. Every item of a page
/// longer than a chunk is bound, in slot order across the chunks: the first
/// slot keeps the plain directory.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_page_longer_than_a_chunk_binds_in_slot_order() {
    let nntp = Nntp::start().await;
    let vault = Vault::new();
    for n in 1..=5usize {
        let bytes = media_bytes(10 * 1024 + n, 20 + n);
        let (nzb, _) = post(&nntp.store, &[(format!("{n}.mkv"), bytes.clone())]);
        let sha = vault.add_nzb(nzb);
        let mut item = movie(
            &format!("m{n}"),
            "Heat",
            1995,
            &sha,
            &format!("{n}.mkv"),
            bytes.len(),
        );
        item.tmdb_id = 100 + n as i64;
        vault.bind(item);
    }
    let catalog = Catalog::open_in_memory().unwrap();
    let api: Arc<dyn ReadyApi> = vault.clone();
    let sync = ReadySync::new(catalog.clone(), nntp.engine(), api, config(500));
    let report = sync.sync_once().await.unwrap();
    assert_eq!(report.bound, 5, "{report:?}");
    assert_eq!(catalog.ready_slot("m1").unwrap().unwrap().path, &HEAT[6..]);
}
