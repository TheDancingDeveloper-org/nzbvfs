//! WI-4548: the Sync page, through the handler without a socket.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use std::time::{SystemTime, UNIX_EPOCH};

use nzbvfs_catalog::{Catalog, ExternalSource, MirrorArr};
use nzbvfs_engine::{ArticleError, ByteSource, Decoded, Engine, MessageId, SizeHint};
use nzbvfs_sab::{
    BlockedTitle, Category, EpisodeOwner, Handler, ImportView, PoolHealth, Request, SabConfig,
    SabService, SyncImport, SyncSnapshot,
};
use serde_json::{Value, json};

struct NoArticles;

impl ByteSource for NoArticles {
    async fn fetch(&self, _id: &MessageId, _hint: SizeHint) -> Result<Decoded, ArticleError> {
        Err(ArticleError::Missing { tried: Vec::new() })
    }
}

fn service(catalog: Catalog) -> SabService<NoArticles> {
    SabService::new(
        SabConfig {
            api_key: "SECRETKEY-9f3".into(),
            complete_dir: "/mnt/x/complete".into(),
            mount_path: std::env::temp_dir(),
            categories: vec![Category::new("*", "")],
            pool: PoolHealth {
                servers: 1,
                state: "configured".into(),
            },
        },
        catalog,
        Arc::new(Engine::with_default_capacity(Arc::new(NoArticles))),
    )
}

fn get(
    service: &SabService<NoArticles>,
    path: &str,
    query: &[(&str, &str)],
) -> (u16, String, String) {
    let request = Request {
        method: "GET".into(),
        path: path.into(),
        query: query
            .iter()
            .map(|(a, b)| (a.to_string(), b.to_string()))
            .collect(),
        headers: BTreeMap::new(),
        body: Vec::new(),
    };
    let response = futures_block(Handler::handle(service, request));
    (
        response.status,
        response.content_type,
        String::from_utf8_lossy(&response.body).into_owned(),
    )
}

fn futures_block<F: std::future::Future>(future: F) -> F::Output {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
        .block_on(future)
}

fn on(catalog: Catalog) -> SabService<NoArticles> {
    service(catalog)
        .with_sync_enabled(true)
        .with_sync_view(Arc::new(|| SyncSnapshot {
            arrs: vec![
                ("Sonarr".into(), "4.0.9.2244".into()),
                ("<b>Radarr</b>".into(), "5.1".into()),
            ],
            step: "dry-run".into(),
            owners: vec![EpisodeOwner {
                series: "<script>alert(1)</script>".into(),
                season: 1,
                episode: 2,
                owner: "usenet".into(),
                reason: "\"quoted\" & <i>bad</i>".into(),
            }],
        }))
}

const KEY: &str = "SECRETKEY-9f3";

/// One request with a chosen method, optionally carrying the API key.
fn call(
    service: &SabService<NoArticles>,
    method: &str,
    path: &str,
    query: &[(&str, &str)],
    keyed: bool,
) -> (u16, String) {
    let mut headers = BTreeMap::new();
    if keyed {
        headers.insert("x-api-key".to_string(), KEY.to_string());
    }
    let request = Request {
        method: method.into(),
        path: path.into(),
        query: query
            .iter()
            .map(|(a, b)| (a.to_string(), b.to_string()))
            .collect(),
        headers,
        body: Vec::new(),
    };
    let response = futures_block(Handler::handle(service, request));
    (
        response.status,
        String::from_utf8_lossy(&response.body).into_owned(),
    )
}

fn now_secs() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_secs() as i64
}

/// Records each run and answers a fixed plan view.
#[derive(Default)]
struct FakeImport {
    runs: Mutex<Vec<bool>>,
}

impl SyncImport for FakeImport {
    fn start(&self, dry_run: bool) -> Result<Value, String> {
        self.runs.lock().unwrap().push(dry_run);
        Ok(json!({"dry_run": dry_run, "to_add": 2}))
    }

    fn view(&self) -> ImportView {
        ImportView {
            blocked: vec![BlockedTitle {
                title: "<b>Show</b>".into(),
                reason: "no nzb profile \"HD\"".into(),
            }],
            cap_sonarr: 5,
            cap_radarr: 3,
        }
    }
}

fn import_on(catalog: Catalog, import: Arc<FakeImport>) -> SabService<NoArticles> {
    service(catalog)
        .with_sync_enabled(true)
        .with_sync_import(import)
}

fn pending_sonarr(service: &SabService<NoArticles>) -> u64 {
    let (status, body) = call(service, "GET", "/api/ui/sync/import", &[], false);
    assert_eq!(status, 200);
    let json: Value = serde_json::from_str(&body).unwrap();
    json["arrs"]["sonarr"]["pending"].as_u64().unwrap()
}

#[test]
fn import_routes_are_absent_when_sync_is_off() {
    let svc = service(Catalog::open_in_memory().unwrap())
        .with_sync_import(Arc::new(FakeImport::default()));
    for (method, path) in [
        ("GET", "/api/ui/sync/import"),
        ("POST", "/api/ui/sync/import"),
        ("DELETE", "/api/ui/sync/import/mirror/sonarr/5"),
    ] {
        assert_eq!(
            call(&svc, method, path, &[], true).0,
            404,
            "{method} {path}"
        );
    }
}

#[test]
fn import_progress_counts_pending_and_today_against_the_caps() {
    let catalog = Catalog::open_in_memory().unwrap();
    catalog.enable_sync_schema().unwrap();
    let now = now_secs();
    catalog
        .add_mirror_item(MirrorArr::Sonarr, ExternalSource::Tvdb, 281, 9001, now)
        .unwrap();
    catalog
        .add_mirror_item(MirrorArr::Sonarr, ExternalSource::Tvdb, 282, 9002, now)
        .unwrap();
    assert!(
        catalog
            .mark_mirror_searched(MirrorArr::Sonarr, 281, now)
            .unwrap()
    );
    let svc = import_on(catalog, Arc::new(FakeImport::default()));

    let (status, body) = call(&svc, "GET", "/api/ui/sync/import", &[], false);
    assert_eq!(status, 200);
    let json: Value = serde_json::from_str(&body).unwrap();
    assert_eq!(
        json["arrs"]["sonarr"],
        json!({"pending": 1, "searched_today": 1, "cap": 5, "room": 4})
    );
    assert_eq!(
        json["arrs"]["radarr"],
        json!({"pending": 0, "searched_today": 0, "cap": 3, "room": 3})
    );
    assert_eq!(json["blocked"][0]["title"], "<b>Show</b>");
    assert!(
        json["blocked"][0]["reason"]
            .as_str()
            .unwrap()
            .contains("HD")
    );
    assert!(!body.contains(KEY), "key leaked");
}

#[test]
fn import_start_is_dry_run_unless_asked_and_needs_the_key() {
    let fake = Arc::new(FakeImport::default());
    let svc = import_on(Catalog::open_in_memory().unwrap(), fake.clone());

    assert_eq!(call(&svc, "POST", "/api/ui/sync/import", &[], false).0, 401);
    let (status, body) = call(&svc, "POST", "/api/ui/sync/import", &[], true);
    assert_eq!(status, 200);
    assert!(body.contains("\"dry_run\":true") && body.contains("\"to_add\":2"));
    let (status, body) = call(
        &svc,
        "POST",
        "/api/ui/sync/import",
        &[("dry_run", "false")],
        true,
    );
    assert_eq!(status, 200);
    assert!(body.contains("\"dry_run\":false"));
    assert_eq!(*fake.runs.lock().unwrap(), vec![true, false]);
}

#[test]
fn import_start_is_not_503_with_sync_on_and_404_with_sync_off() {
    // WI-4955 B2: the import is wired in the binary, so start answers with the
    // run, never the 503 "not available" of an unwired service.
    let fake = Arc::new(FakeImport::default());
    let on = import_on(Catalog::open_in_memory().unwrap(), fake.clone());
    let (status, _) = call(&on, "POST", "/api/ui/sync/import", &[], true);
    assert_ne!(status, 503);
    assert_eq!(status, 200);
    assert_eq!(*fake.runs.lock().unwrap(), vec![true]);

    let off = service(Catalog::open_in_memory().unwrap())
        .with_sync_import(Arc::new(FakeImport::default()));
    assert_eq!(call(&off, "POST", "/api/ui/sync/import", &[], true).0, 404);
}

#[test]
fn import_start_answers_503_when_no_import_is_wired() {
    let svc = service(Catalog::open_in_memory().unwrap()).with_sync_enabled(true);
    assert_eq!(call(&svc, "POST", "/api/ui/sync/import", &[], true).0, 503);
}

#[test]
fn removing_a_mirror_title_needs_the_key_and_gives_it_back() {
    let catalog = Catalog::open_in_memory().unwrap();
    catalog.enable_sync_schema().unwrap();
    catalog
        .add_mirror_item(
            MirrorArr::Sonarr,
            ExternalSource::Tvdb,
            281,
            9001,
            now_secs(),
        )
        .unwrap();
    let svc = import_on(catalog, Arc::new(FakeImport::default()));
    let path = "/api/ui/sync/import/mirror/sonarr/281";

    assert_eq!(call(&svc, "DELETE", path, &[], false).0, 401);
    assert_eq!(pending_sonarr(&svc), 1, "refused delete must not remove");

    let (status, body) = call(&svc, "DELETE", path, &[], true);
    assert_eq!(status, 200);
    assert!(body.contains("\"removed\":true"));
    assert_eq!(pending_sonarr(&svc), 0);
    assert_eq!(call(&svc, "DELETE", path, &[], true).0, 404);

    assert_eq!(
        call(
            &svc,
            "DELETE",
            "/api/ui/sync/import/mirror/tvdb/281",
            &[],
            true
        )
        .0,
        400
    );
    assert_eq!(
        call(
            &svc,
            "DELETE",
            "/api/ui/sync/import/mirror/sonarr/abc",
            &[],
            true
        )
        .0,
        400
    );
}

#[test]
fn sync_is_absent_when_off() {
    let svc = service(Catalog::open_in_memory().unwrap());
    for path in ["/ui/sync", "/ui/p/sync", "/api/ui/sync"] {
        assert_eq!(get(&svc, path, &[]).0, 404, "{path}");
    }
    let (_, _, page) = get(&svc, "/ui/queue", &[]);
    assert!(!page.contains("/ui/sync"), "nav link must be hidden");
}

#[test]
fn sync_page_renders_fixture_state_escaped_without_keys() {
    let catalog = Catalog::open_in_memory().unwrap();
    catalog.enable_sync_schema().unwrap();
    catalog.start_swap("show<x>", 1, 2, "to_disk", 100).unwrap();
    catalog
        .record_swap_error("show<x>", 1, 2, "boom <script>", 120)
        .unwrap();
    let svc = on(catalog);
    let (status, _, shell) = get(&svc, "/ui/sync", &[]);
    assert_eq!(status, 200);
    assert!(shell.contains("href=\"/ui/sync\""));
    let (status, _, body) = get(&svc, "/ui/p/sync", &[]);
    assert_eq!(status, 200);
    assert!(body.contains("4.0.9.2244") && body.contains("dry-run") && body.contains("usenet"));
    assert!(body.contains("S01E02") && body.contains("to_disk"));
    assert!(body.contains("boom &lt;script&gt;") && body.contains("show&lt;x&gt;"));
    assert!(!body.contains("<script>") && !body.contains("<b>Radarr"));
    assert!(!body.contains("<i>bad"));
    let (_, _, json) = get(&svc, "/api/ui/sync", &[]);
    for out in [&shell, &body, &json] {
        assert!(!out.contains("SECRETKEY"), "key leaked");
    }
}

#[test]
fn import_panel_shows_counts_blocked_titles_and_remove_controls_escaped() {
    let catalog = Catalog::open_in_memory().unwrap();
    catalog.enable_sync_schema().unwrap();
    catalog
        .add_mirror_item(
            MirrorArr::Sonarr,
            ExternalSource::Tvdb,
            281,
            9001,
            now_secs(),
        )
        .unwrap();
    let svc = on(catalog).with_sync_import(Arc::new(FakeImport::default()));

    let (status, _, body) = get(&svc, "/ui/p/sync", &[]);
    assert_eq!(status, 200);
    assert!(body.contains("Import library"), "panel heading");
    assert!(
        body.contains("hx-post=\"/api/ui/sync/import\""),
        "preview button"
    );
    assert!(
        body.contains("hx-post=\"/api/ui/sync/import?dry_run=false\""),
        "start button"
    );
    assert!(body.contains("hx-confirm="), "start asks first");
    // Sonarr: one title waiting, the cap from the fake import (5) and its room.
    assert!(body.contains("<td>Sonarr</td><td>1</td><td>0</td><td>5</td><td>5</td>"));
    assert!(body.contains("<td>Radarr</td><td>0</td><td>0</td><td>3</td><td>3</td>"));
    // Blocked titles are escaped, the reason's quotes too.
    assert!(body.contains("&lt;b&gt;Show&lt;/b&gt;"), "{body}");
    assert!(body.contains("no nzb profile &quot;HD&quot;"), "{body}");
    assert!(!body.contains("<b>Show</b>"));
    // Remove-from-mirror targets the one title, by arr and id.
    assert!(body.contains("hx-delete=\"/api/ui/sync/import/mirror/sonarr/281\""));
    assert!(body.contains("<td>tvdb</td><td>281</td>"));
    assert!(!body.contains(KEY), "key leaked");
}

#[test]
fn import_panel_still_renders_without_an_import_wired() {
    let catalog = Catalog::open_in_memory().unwrap();
    let svc = on(catalog);
    let (status, _, body) = get(&svc, "/ui/p/sync", &[]);
    assert_eq!(status, 200);
    assert!(body.contains("Import library"));
    assert!(body.contains("No titles held back."));
    assert!(body.contains("No mirror titles waiting for a search."));
}
