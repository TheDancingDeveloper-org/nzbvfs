//! The nzb-explorer source (WI-5693): `HttpExplorerApi` against a scripted
//! nzb-explorer (cursor paging, `has_more`, `removed`, `X-Api-Key`, NZB fetch),
//! and `ReadySync` over it end to end on the mock NNTP fixture.

mod common;

use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpListener;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use common::*;
use nzbvfs_catalog::Catalog;
use nzbvfs_ready::{
    ApiError, ChangesOutcome, HttpExplorerApi, ReadyApi, ReadyItem, ReadySync, SyncConfig, explorer,
};
use sha2::{Digest, Sha256};

#[derive(Debug, Clone)]
struct Seen {
    line: String,
    key: Option<String>,
    auth: Option<String>,
    body: String,
}

/// Answer each request with `respond(request)`; record what came in.
fn serve(
    respond: impl Fn(&Seen) -> (u16, Vec<u8>) + Send + 'static,
) -> (String, Arc<Mutex<Vec<Seen>>>) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let seen = Arc::new(Mutex::new(Vec::new()));
    let log = seen.clone();
    std::thread::spawn(move || {
        for stream in listener.incoming() {
            let Ok(mut stream) = stream else { break };
            let mut reader = BufReader::new(stream.try_clone().unwrap());
            let mut line = String::new();
            reader.read_line(&mut line).unwrap();
            let mut request = Seen {
                line: line.trim().to_string(),
                key: None,
                auth: None,
                body: String::new(),
            };
            let mut length = 0usize;
            loop {
                let mut header = String::new();
                reader.read_line(&mut header).unwrap();
                let header = header.trim();
                if header.is_empty() {
                    break;
                }
                let (name, value) = header.split_once(':').unwrap();
                match name.to_ascii_lowercase().as_str() {
                    "x-api-key" => request.key = Some(value.trim().into()),
                    "authorization" => request.auth = Some(value.trim().into()),
                    "content-length" => length = value.trim().parse().unwrap(),
                    _ => {}
                }
            }
            let mut body = vec![0u8; length];
            reader.read_exact(&mut body).unwrap();
            request.body = String::from_utf8(body.clone()).unwrap();
            let (status, body) = respond(&request);
            log.lock().unwrap().push(request);
            let out = format!(
                "HTTP/1.1 {status} X\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                body.len()
            );
            stream.write_all(out.as_bytes()).unwrap();
            stream.write_all(&body).unwrap();
        }
    });
    (base, seen)
}

fn id(n: u8) -> String {
    format!("{n:064x}")
}

fn feed_item(n: u8, title: &str, category: i64) -> String {
    format!(
        r#"{{"id":"{}","title":"{title}","category":{category},"size_bytes":1000,"tmdb_id":949,"imdb_id":113277,"health_state":"healthy","last_checked_at":"2026-12-17T10:00:00.000000Z","updated_at":"2026-12-17T10:00:00.000000Z","nzb_url":"/api/v1/nzb/{}"}}"#,
        id(n),
        id(n)
    )
}

fn changes(api: &HttpExplorerApi, since: i64, limit: usize) -> nzbvfs_ready::ChangesPage {
    match api.changes(since, limit).unwrap() {
        ChangesOutcome::Changes(page) => page,
        ChangesOutcome::Gone => panic!("the explorer feed has no 410"),
    }
}

#[test]
fn the_client_follows_the_cursor_and_sends_the_key() {
    let (base, seen) = serve(|request| {
        let line = request.line.as_str();
        let body = if line.contains("since=") && line.contains(&format!("2000_{}", id(2))) {
            // Resuming inside one microsecond uses the full cursor.
            format!(
                r#"{{"items":[],"removed":["{}"],"next_cursor":"3000_{}","has_more":false}}"#,
                id(1),
                id(9)
            )
        } else if line.contains("since=") {
            format!(
                r#"{{"items":[{}],"removed":[],"next_cursor":"2000_{}","has_more":true}}"#,
                feed_item(2, "Show.S01E02.720p", 5040),
                id(2)
            )
        } else {
            format!(
                r#"{{"items":[{}],"removed":[],"next_cursor":"1000_{}","has_more":true}}"#,
                feed_item(1, "Heat.1995.1080p", 2040),
                id(1)
            )
        };
        (200, body.into_bytes())
    });
    let api = HttpExplorerApi::new(
        &format!("{base}/api/v1/"),
        "sekrit".into(),
        Duration::from_secs(5),
    );

    // First page: no `since`, the configured limit, the key header.
    let page = changes(&api, 0, 200);
    assert_eq!((page.next_seq, page.has_more), (1000, true));
    assert_eq!(page.changes.len(), 1);
    assert_eq!(page.changes[0].action, "bind");
    assert_eq!(page.changes[0].slot, id(1));
    let item = page.changes[0].item.as_ref().unwrap();
    assert_eq!(
        (item.title.as_str(), item.year, item.nzb_sha256.as_str()),
        ("Heat", 1995, id(1).as_str())
    );

    // has_more: continue from the stored microseconds (the full cursor is
    // remembered, so a tie inside that microsecond cannot repeat the page).
    let page = changes(&api, page.next_seq, 200);
    assert_eq!((page.next_seq, page.has_more), (2000, true));
    let item = page.changes[0].item.as_ref().unwrap();
    assert_eq!((item.season, item.episode), (1, 2));

    // The last page evicts what left `healthy`.
    let page = changes(&api, page.next_seq, 200);
    assert_eq!((page.next_seq, page.has_more), (3000, false));
    assert_eq!(page.changes.len(), 1);
    assert_eq!(
        (
            page.changes[0].action.as_str(),
            page.changes[0].slot.as_str()
        ),
        ("unbind", id(1).as_str())
    );

    let seen = seen.lock().unwrap();
    assert_eq!(seen.len(), 3);
    assert!(
        seen.iter().all(|s| s.key.as_deref() == Some("sekrit")),
        "{seen:?}"
    );
    assert_eq!(seen[0].line, "GET /api/v1/ready?limit=200 HTTP/1.1");
    assert!(seen[1].line.contains("&since=1000_"), "{}", seen[1].line);
    assert!(
        seen[1].line.contains(&format!("1000_{}", id(1))),
        "the remembered cursor carries the id: {}",
        seen[1].line
    );
    assert!(
        seen[2].line.contains(&format!("since=2000_{}", id(2))),
        "{}",
        seen[2].line
    );
}

#[test]
fn a_restart_resumes_from_the_stored_microseconds() {
    let (base, seen) = serve(|_| {
        (
            200,
            br#"{"items":[],"removed":[],"next_cursor":null,"has_more":false}"#.to_vec(),
        )
    });
    let api = HttpExplorerApi::new(&base, "k".into(), Duration::from_secs(5));
    let page = changes(&api, 1234, 5000);
    assert_eq!(
        (page.next_seq, page.has_more, page.changes.len()),
        (1234, false, 0)
    );
    let line = seen.lock().unwrap()[0].line.clone();
    // The limit is capped at the API's 1000; the cursor has an empty id.
    assert_eq!(line, "GET /api/v1/ready?limit=1000&since=1234_ HTTP/1.1");
}

#[test]
fn nzbs_come_from_the_nzb_endpoint_with_the_key() {
    let (base, seen) = serve(|request| match request.line.as_str() {
        l if l.contains("/api/v1/nzb/missing") => (404, b"{}".to_vec()),
        l if l.contains("/api/v1/nzb/busy") => (503, b"{}".to_vec()),
        l if l.contains("/api/v1/nzb/") => (200, b"<nzb/>".to_vec()),
        _ => (404, Vec::new()),
    });
    let api = HttpExplorerApi::new(&base, "sekrit".into(), Duration::from_secs(5));
    assert_eq!(api.fetch_nzb(&id(7), &id(7)).unwrap(), b"<nzb/>");
    let error: ApiError = api.fetch_nzb("missing", "").unwrap_err();
    assert!(!error.transient, "{error}");
    assert!(api.fetch_nzb("busy", "").unwrap_err().transient);
    let seen = seen.lock().unwrap();
    assert_eq!(seen[0].line, format!("GET /api/v1/nzb/{} HTTP/1.1", id(7)));
    assert!(seen.iter().all(|s| s.key.as_deref() == Some("sekrit")));
    // The key never reaches an error message.
    assert!(!error.message.contains("sekrit"));
}

#[test]
fn an_empty_list_clears_nothing_the_feed_cannot_refill() {
    let api = HttpExplorerApi::new("http://127.0.0.1:1", "k".into(), Duration::from_secs(1));
    match api.list("", 10, None).unwrap() {
        nzbvfs_ready::ListOutcome::Page { page, seq, .. } => {
            assert!(page.items.is_empty());
            assert_eq!(seq, 0);
        }
        other => panic!("{other:?}"),
    }
    assert!(explorer::to_ready_item(&Default::default()).is_err());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_bad_name_is_rejected_without_fetching_or_opening() {
    let nntp = Nntp::start().await;
    let tmp = tempfile::tempdir().unwrap();

    let bytes = media_bytes(20 * 1024, 9);
    let (nzb, _) = post(&nntp.store, &[("bad.mkv".into(), bytes.clone())]);
    let sha = sha_hex(&nzb);
    let (base, seen) = serve(move |request| {
        if request.line.contains("/api/v1/nzb/") {
            (200, nzb.clone())
        } else {
            (
                200,
                br#"{"items":[],"removed":[],"next_cursor":null,"has_more":false}"#.to_vec(),
            )
        }
    });
    let item = ReadyItem {
        slot: sha.clone(),
        release_id: sha.clone(),
        nzb_sha256: sha.clone(),
        title: "a1b2c3d4e5f60708090a0b0c".into(),
        media_type: "movie".into(),
        year: 2000,
        container: "mkv".into(),
        ..ReadyItem::default()
    };
    let catalog = Catalog::open(tmp.path().join("c.sqlite")).unwrap();
    let api: Arc<dyn ReadyApi> = Arc::new(HttpExplorerApi::new(
        &base,
        "sekrit".into(),
        Duration::from_secs(5),
    ));
    let sync = ReadySync::new(catalog.clone(), nntp.engine(), api, SyncConfig::default());
    let applied = sync.apply(&item).await.unwrap();

    assert!(
        matches!(applied, nzbvfs_ready::Applied::Failed { .. }),
        "{applied:?}"
    );
    assert!(catalog.ready_slot(&item.slot).unwrap().is_none());
    assert!(
        seen.lock()
            .unwrap()
            .iter()
            .all(|request| !request.line.contains("/api/v1/nzb/")),
        "a rejected name must not fetch the NZB"
    );
}

#[test]
fn feedback_posts_the_explorer_body_with_the_api_key() {
    let (base, seen) = serve(|_| (204, Vec::new()));
    let api = HttpExplorerApi::new(&base, "sekrit".into(), Duration::from_secs(5));
    let feedback = nzbvfs_ready::Feedback {
        release_id: id(7),
        nzb_sha256: id(7),
        reason: "health".into(),
        advertised_size: 0,
        actual_size: 0,
        planner: String::new(),
        detail: "article missing".into(),
        offset: Some(4096),
        kind: nzbvfs_ready::FeedbackKind::MissingArticles,
    };
    api.feedback(&feedback).unwrap();
    let seen = seen.lock().unwrap();
    assert_eq!(seen.len(), 1);
    assert_eq!(seen[0].line, "POST /api/v1/ready/feedback HTTP/1.1");
    assert_eq!(seen[0].key.as_deref(), Some("sekrit"));
    assert_eq!(seen[0].auth, None);
    assert_eq!(
        serde_json::from_str::<serde_json::Value>(&seen[0].body).unwrap(),
        serde_json::json!({
            "id": id(7),
            "reason": "missing_articles",
            "detail": "article missing",
            "offset": 4096,
        })
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn unrecoverable_missing_articles_use_the_explorer_vocabulary() {
    let nntp = Nntp::start().await;
    let tmp = tempfile::tempdir().unwrap();
    let data = media_bytes(100 * 1024, 6);
    let (nzb, posted) = post(&nntp.store, &[("Broken.mkv".into(), data.clone())]);
    // The intake completeness check reports the missing article through the
    // real ReadySync -> unrecoverable path.
    nntp.store
        .remove(&posted[0].articles[3].message_id)
        .unwrap();
    let sha = sha_hex(&nzb);
    let (base, seen) = serve(move |request| {
        if request.line.contains("/api/v1/nzb/") {
            (200, nzb.clone())
        } else {
            (204, Vec::new())
        }
    });
    let item = ReadyItem {
        slot: sha.clone(),
        release_id: sha.clone(),
        nzb_sha256: sha.clone(),
        title: "Broken".into(),
        media_type: "movie".into(),
        year: 2010,
        container: "mkv".into(),
        ..ReadyItem::default()
    };
    let catalog = Catalog::open(tmp.path().join("c.sqlite")).unwrap();
    let api: Arc<dyn ReadyApi> = Arc::new(HttpExplorerApi::new(
        &base,
        "sekrit".into(),
        Duration::from_secs(5),
    ));
    let config = SyncConfig {
        check_intake: true,
        ..SyncConfig::default()
    };
    let sync = ReadySync::new(catalog, nntp.engine(), api, config);
    let applied = sync.apply(&item).await.unwrap();
    assert!(
        matches!(
            applied,
            nzbvfs_ready::Applied::Failed { reported: true, .. }
        ),
        "{applied:?}"
    );

    let seen = seen.lock().unwrap();
    let report = seen
        .iter()
        .find(|request| request.line.starts_with("POST /api/v1/ready/feedback "))
        .unwrap_or_else(|| panic!("no feedback request in {seen:?}"));
    assert_eq!(report.key.as_deref(), Some("sekrit"));
    assert_eq!(report.auth, None);
    let body = serde_json::from_str::<serde_json::Value>(&report.body).unwrap();
    assert_eq!(body["id"], sha);
    assert_eq!(body["reason"], "missing_articles");
    assert!(
        body.get("offset").is_none(),
        "no byte offset for this failure: {body}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn unrecoverable_layout_failure_uses_the_explorer_vocabulary() {
    let nntp = Nntp::start().await;
    let tmp = tempfile::tempdir().unwrap();
    let bytes = b"not an NZB".to_vec();
    let sha = format!("{:x}", Sha256::digest(&bytes));
    let (base, seen) = serve(move |request| {
        if request.line.contains("/api/v1/nzb/") {
            (200, bytes.clone())
        } else {
            (204, Vec::new())
        }
    });
    let item = ReadyItem {
        slot: sha.clone(),
        release_id: sha.clone(),
        nzb_sha256: sha.clone(),
        title: "Broken".into(),
        media_type: "movie".into(),
        year: 2010,
        container: "mkv".into(),
        ..ReadyItem::default()
    };
    let catalog = Catalog::open(tmp.path().join("c.sqlite")).unwrap();
    let api: Arc<dyn ReadyApi> = Arc::new(HttpExplorerApi::new(
        &base,
        "sekrit".into(),
        Duration::from_secs(5),
    ));
    let sync = ReadySync::new(catalog, nntp.engine(), api, SyncConfig::default());
    let applied = sync.apply(&item).await.unwrap();
    assert!(
        matches!(
            applied,
            nzbvfs_ready::Applied::Failed { reported: true, .. }
        ),
        "{applied:?}"
    );

    let seen = seen.lock().unwrap();
    let report = seen
        .iter()
        .find(|request| request.line.starts_with("POST /api/v1/ready/feedback "))
        .unwrap_or_else(|| panic!("no feedback request in {seen:?}"));
    assert_eq!(report.key.as_deref(), Some("sekrit"));
    assert_eq!(report.auth, None);
    let body = serde_json::from_str::<serde_json::Value>(&report.body).unwrap();
    assert_eq!(body["id"], sha);
    assert_eq!(body["reason"], "layout");
    assert!(
        body.get("offset").is_none(),
        "no byte offset for this failure: {body}"
    );
}

/// Whether the mock's path part of `line` is `/api/v1/ready` with `since`.
fn since_of(line: &str) -> Option<String> {
    let query = line.split_whitespace().nth(1)?.split_once('?')?.1;
    query
        .split('&')
        .find_map(|p| p.strip_prefix("since=").map(str::to_string))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_ready_tree_follows_the_feed_and_evicts_what_leaves_healthy() {
    let nntp = Nntp::start().await;
    let tmp = tempfile::tempdir().unwrap();

    let heat = media_bytes(70 * 1024 + 3, 1);
    let (heat_nzb, _) = post(&nntp.store, &[("Heat.1995.1080p.mkv".into(), heat.clone())]);
    let heat_id = sha_hex(&heat_nzb);
    let ep = media_bytes(50 * 1024 + 11, 2);
    let (ep_nzb, _) = post(&nntp.store, &[("Show.S02E07.mkv".into(), ep.clone())]);
    let ep_id = sha_hex(&ep_nzb);

    let item = |id: &str, title: &str, category: i64| {
        format!(
            r#"{{"id":"{id}","title":"{title}","category":{category},"size_bytes":1,"tmdb_id":949,"imdb_id":null,"health_state":"healthy","last_checked_at":null,"updated_at":"2026-12-17T10:00:00.000000Z","nzb_url":"/api/v1/nzb/{id}"}}"#
        )
    };
    let (heat_item, ep_item) = (
        item(&heat_id, "Heat.1995.1080p.BluRay", 2040),
        item(&ep_id, "The.Office.US.S02E07.720p", 5040),
    );
    let removed_phase = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let phase = removed_phase.clone();
    let (heat_nzb2, ep_nzb2) = (heat_nzb.clone(), ep_nzb.clone());
    let (hid, eid) = (heat_id.clone(), ep_id.clone());
    let (base, seen) = serve(move |request| {
        let line = request.line.as_str();
        if line.contains("/api/v1/nzb/") {
            return if line.contains(&hid) {
                (200, heat_nzb2.clone())
            } else if line.contains(&eid) {
                (200, ep_nzb2.clone())
            } else {
                (404, Vec::new())
            };
        }
        let body = match since_of(line).as_deref() {
            None => format!(
                r#"{{"items":[{heat_item}],"removed":[],"next_cursor":"100_{hid}","has_more":true}}"#
            ),
            Some(s) if s.starts_with("100_") => format!(
                r#"{{"items":[{ep_item}],"removed":[],"next_cursor":"200_{eid}","has_more":false}}"#
            ),
            Some(_) if phase.load(std::sync::atomic::Ordering::SeqCst) => format!(
                r#"{{"items":[],"removed":["{hid}"],"next_cursor":"300_{hid}","has_more":false}}"#
            ),
            Some(s) => {
                format!(r#"{{"items":[],"removed":[],"next_cursor":"{s}","has_more":false}}"#)
            }
        };
        (200, body.into_bytes())
    });

    let engine = nntp.engine();
    let catalog = Catalog::open(tmp.path().join("c.sqlite")).unwrap();
    let api: Arc<dyn ReadyApi> = Arc::new(HttpExplorerApi::new(
        &base,
        "sekrit".into(),
        Duration::from_secs(10),
    ));
    let sync = ReadySync::new(
        catalog.clone(),
        engine.clone(),
        api,
        SyncConfig {
            page_limit: 1,
            open_concurrency: 2,
            intake_concurrency: 4,
            retry_after: Duration::ZERO,
            check_intake: false,
            one_slot_per_title: true,
            ..SyncConfig::default()
        },
    );

    // First pass: the empty `list` is the (empty) full sync, then the feed is
    // read from the start and followed through `has_more`.
    let report = sync.sync_once().await.unwrap();
    assert!(report.full);
    assert_eq!(catalog.ready_seq().unwrap(), Some(0));
    let report = sync.sync_once().await.unwrap();
    assert_eq!(
        (report.bound, report.opened, report.failed),
        (2, 2, 0),
        "{report:?}"
    );
    assert_eq!(catalog.ready_seq().unwrap(), Some(200));
    let mut paths: Vec<String> = catalog
        .ready_slots()
        .unwrap()
        .into_iter()
        .map(|b| b.path)
        .collect();
    paths.sort();
    assert_eq!(
        paths,
        [
            "/Movies/Heat (1995)/Heat (1995).mkv",
            "/TV/The Office US/Season 02/The Office US - S02E07.mkv"
        ]
    );
    let heat_binding = catalog.ready_slot(&heat_id).unwrap().unwrap();
    assert_eq!(heat_binding.size, heat.len() as u64);

    // Idle pass: nothing changes, and a later pass is not a full sync.
    let report = sync.sync_once().await.unwrap();
    assert!(!report.full);
    assert_eq!(report.bound + report.unbound, 0, "{report:?}");

    // Heat leaves `healthy`: the next pass evicts it and keeps the episode.
    removed_phase.store(true, std::sync::atomic::Ordering::SeqCst);
    let report = sync.sync_once().await.unwrap();
    assert_eq!(report.unbound, 1, "{report:?}");
    assert_eq!(catalog.ready_seq().unwrap(), Some(300));
    assert!(catalog.ready_slot(&heat_id).unwrap().is_none());
    assert!(catalog.ready_slot(&ep_id).unwrap().is_some());

    let seen = seen.lock().unwrap();
    assert!(seen.iter().all(|s| s.key.as_deref() == Some("sekrit")));
    assert!(
        seen.iter()
            .any(|s| s.line.contains(&format!("/api/v1/nzb/{heat_id}")))
    );
}
