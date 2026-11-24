//! WI-4546: the embedded web UI, through the handler without a socket.

use std::collections::BTreeMap;
use std::sync::Arc;

use nzbvfs_catalog::{Catalog, NewMember};
use nzbvfs_engine::audit::{AuditStore, Health, HealthState};
use nzbvfs_engine::{
    ArticleError, ByteSource, Chunk, Container, Decoded, Engine, Layout, MemberLayout, MessageId,
    SegmentRef, SizeHint, VolumeLayout,
};
use nzbvfs_sab::{Category, Handler, PoolHealth, Request, SabConfig, SabService, esc};

struct NoArticles;

impl ByteSource for NoArticles {
    async fn fetch(&self, _id: &MessageId, _hint: SizeHint) -> Result<Decoded, ArticleError> {
        Err(ArticleError::Missing { tried: Vec::new() })
    }
}

fn layout() -> Layout {
    Layout {
        version: 1,
        container: Container::Plain,
        members: vec![MemberLayout {
            name: "a.mkv".into(),
            size: 1_000,
            chunks: vec![Chunk {
                volume: 0,
                data_start: 0,
                len: 1_000,
                iv: None,
            }],
        }],
        volumes: vec![VolumeLayout {
            name: "a.mkv".into(),
            length: 1_000,
            segments: vec![SegmentRef {
                message_id: "<x@nzbvfs.invalid>".into(),
                number: 1,
                encoded_bytes: 1_000,
            }],
        }],
        parity: None,
        crypt: None,
    }
}

const EVIL: &str = "<script>alert(1)</script>\"'&.mkv";

fn service(catalog: Catalog) -> SabService<NoArticles> {
    SabService::new(
        SabConfig {
            api_key: "k".into(),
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

#[test]
fn shell_routes_serve_html() {
    let svc = service(Catalog::open_in_memory().unwrap());
    for path in [
        "/",
        "/ui",
        "/ui/queue",
        "/ui/streams",
        "/ui/library",
        "/ui/providers",
    ] {
        let (status, ctype, body) = get(&svc, path, &[]);
        assert_eq!(status, 200, "{path}");
        assert!(ctype.starts_with("text/html"), "{path}: {ctype}");
        assert!(
            body.contains("<!doctype html>") && body.contains("hx-get="),
            "{path}"
        );
        assert!(
            !body.contains("http://") && !body.contains("https://"),
            "{path}"
        );
    }
}

#[test]
fn assets_have_correct_content_types() {
    let svc = service(Catalog::open_in_memory().unwrap());
    let (s, c, b) = get(&svc, "/ui/assets/htmx.min.js", &[]);
    assert_eq!(
        (s, c.as_str()),
        (200, "application/javascript; charset=utf-8")
    );
    assert!(b.contains("htmx"));
    let (_, c, _) = get(&svc, "/ui/assets/app.js", &[]);
    assert_eq!(c, "application/javascript; charset=utf-8");
    let (_, c, _) = get(&svc, "/ui/assets/style.css", &[]);
    assert_eq!(c, "text/css; charset=utf-8");
    assert_eq!(get(&svc, "/ui/assets/nope.js", &[]).0, 404);
}

#[test]
fn escapes_malicious_file_names() {
    assert_eq!(
        esc("<a href=\"x\">'&`"),
        "&lt;a href=&quot;x&quot;&gt;&#39;&amp;&#96;"
    );
    let catalog = Catalog::open_in_memory().unwrap();
    catalog
        .insert(
            &NewMember::new(format!("/lib/{EVIL}"), b"nzb".to_vec(), 0, 10, 1)
                .with_release_name(EVIL)
                .with_sab_nzo_id("nzo_evil"),
        )
        .unwrap();
    let svc = service(catalog);
    for panel in ["queue", "library"] {
        let (status, ctype, body) = get(&svc, &format!("/ui/p/{panel}"), &[]);
        assert_eq!(status, 200);
        assert!(ctype.starts_with("text/html"));
        assert!(!body.contains("<script>"), "{panel} leaked a tag: {body}");
        assert!(!body.contains(EVIL), "{panel}");
    }
    let (_, _, body) = get(&svc, "/ui/p/queue", &[]);
    assert!(body.contains("&lt;script&gt;alert(1)&lt;/script&gt;"));
}

#[test]
fn bad_filter_values_do_not_reach_links() {
    let svc = service(Catalog::open_in_memory().unwrap());
    let (_, _, body) = get(&svc, "/ui/queue", &[("state", "\"><script>x</script>")]);
    assert!(!body.contains("<script>x"));
}

fn seeded_health(state: HealthState, name: &str, nzo: &str) -> Catalog {
    let catalog = Catalog::open_in_memory().unwrap();
    let id = catalog
        .insert(
            &NewMember::new(format!("/lib/{name}"), b"nzb".to_vec(), 0, 10, 1)
                .with_release_name(name)
                .with_sab_nzo_id(nzo),
        )
        .unwrap();
    catalog.mark_ready(id, &layout(), 1).unwrap();
    catalog
        .save(
            id,
            &Health {
                state,
                checked_at: Some(1_700_000_000),
                reason: Some(EVIL.into()),
                ..Health::unchecked()
            },
        )
        .unwrap();
    catalog
}

#[test]
fn attention_chip_links_to_a_list_with_reasons() {
    let svc = service(seeded_health(HealthState::Suspect, "Show.S01", "nzo_s"));
    let (_, _, strip) = get(&svc, "/ui/p/strip", &[]);
    assert!(strip.contains("href=\"/ui/attention\""), "{strip}");
    let (s, _, page) = get(&svc, "/ui/attention", &[]);
    assert_eq!(s, 200);
    assert!(page.contains("/ui/p/attention"));
    let (_, _, panel) = get(&svc, "/ui/p/attention", &[]);
    assert!(
        panel.contains("PAR2 does not cover a missing article"),
        "{panel}"
    );
    assert!(panel.contains("missing on every server"), "{panel}");
    assert!(
        panel.contains("full re-check is queued or has run"),
        "{panel}"
    );
    assert!(panel.contains("/recheck"), "{panel}");
    assert!(!panel.contains("<script>"), "{panel}");
}

#[test]
fn suspect_badge_is_explained_and_legend_present() {
    let svc = service(seeded_health(HealthState::Suspect, "Show.S01", "nzo_s"));
    let (_, _, panel) = get(&svc, "/ui/p/library", &[]);
    assert!(
        panel.contains("title=\"Marked suspect because a read suggests damage"),
        "{panel}"
    );
    assert!(
        panel.contains("PAR2 does not cover a missing article"),
        "{panel}"
    );
    assert!(panel.contains("missing on every server"), "{panel}");
    assert!(
        panel.contains("full re-check is queued or has run"),
        "{panel}"
    );
    assert!(panel.contains("Last audit: 2023-11-14"), "{panel}");
    assert!(!panel.contains("Last re-check"), "{panel}");
    assert!(panel.contains("class=\"legend\""));
}

#[test]
fn library_filters_return_the_right_rows() {
    let svc = service(seeded_health(
        HealthState::Degraded,
        "Only.Degraded",
        "nzo_d",
    ));
    let (_, _, hit) = get(&svc, "/ui/p/library", &[("health", "degraded")]);
    assert!(hit.contains("Only.Degraded"));
    let (_, _, miss) = get(&svc, "/ui/p/library", &[("health", "suspect")]);
    assert!(!miss.contains("Only.Degraded"));
}
