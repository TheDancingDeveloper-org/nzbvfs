//! WI-4548: the Sync page, through the handler without a socket.

use std::collections::BTreeMap;
use std::sync::Arc;

use nzbvfs_catalog::Catalog;
use nzbvfs_engine::{ArticleError, ByteSource, Decoded, Engine, MessageId, SizeHint};
use nzbvfs_sab::{
    Category, EpisodeOwner, Handler, PoolHealth, Request, SabConfig, SabService, SyncSnapshot,
};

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
