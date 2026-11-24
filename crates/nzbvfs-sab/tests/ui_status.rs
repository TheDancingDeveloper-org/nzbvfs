//! T10: the GUI status API (`/api/ui/`, WI-4545), through the handler without
//! a socket. Each endpoint's shape is pinned; sync is 404 while its flag is
//! off; POSTs refuse a foreign Origin; none of these routes needs the API key.

use std::collections::BTreeMap;
use std::sync::Arc;

use nzbvfs_catalog::{Catalog, NewMember};
use nzbvfs_engine::audit::{AuditStore, Health, HealthState};
use nzbvfs_engine::{
    ArticleError, ByteSource, Chunk, Container, Decoded, Engine, Layout, MemberLayout, MessageId,
    SegmentRef, SizeHint, VolumeLayout,
};
use nzbvfs_sab::{Category, Handler, PoolHealth, Request, Response, SabConfig, SabService};
use serde_json::{Value, json};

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

fn seeded() -> (Catalog, i64, i64) {
    let catalog = Catalog::open_in_memory().unwrap();
    let ready = catalog
        .insert(
            &NewMember::new("/lib/A/a.mkv", b"nzb".to_vec(), 0, 1_000, 1)
                .with_release_name("A.1080p")
                .with_sab_nzo_id("nzo_ready"),
        )
        .unwrap();
    catalog.mark_ready(ready, &layout(), 1).unwrap();
    catalog
        .save(
            ready,
            &Health {
                state: HealthState::Unplayable,
                checked_at: Some(1_700_000_000),
                reason: Some("articles missing".into()),
                ..Health::unchecked()
            },
        )
        .unwrap();
    let pending = catalog
        .insert(
            &NewMember::new("/lib/B/b.mkv", b"nzb".to_vec(), 0, 1_000, 1)
                .with_release_name("B.1080p")
                .with_sab_nzo_id("nzo_pending"),
        )
        .unwrap();
    (catalog, ready, pending)
}

fn service(catalog: Catalog) -> SabService<NoArticles> {
    SabService::new(
        SabConfig {
            api_key: "fixture-key".into(),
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

fn req(method: &str, path: &str, query: &[(&str, &str)], origin: Option<&str>) -> Request {
    let mut headers = BTreeMap::new();
    headers.insert("host".to_string(), "nzbvfs.local:8080".to_string());
    if let Some(origin) = origin {
        headers.insert("origin".to_string(), origin.to_string());
    }
    Request {
        method: method.into(),
        path: path.into(),
        query: query
            .iter()
            .map(|(a, b)| (a.to_string(), b.to_string()))
            .collect(),
        headers,
        body: Vec::new(),
    }
}

async fn call(service: &SabService<NoArticles>, request: Request) -> (u16, Value) {
    let Response { status, body, .. } = Handler::handle(service, request).await;
    (status, serde_json::from_slice(&body).unwrap_or(Value::Null))
}

async fn get(service: &SabService<NoArticles>, path: &str, query: &[(&str, &str)]) -> (u16, Value) {
    call(service, req("GET", path, query, None)).await
}

fn keys(value: &Value) -> Vec<&str> {
    let mut keys: Vec<&str> = value
        .as_object()
        .unwrap()
        .keys()
        .map(String::as_str)
        .collect();
    keys.sort_unstable();
    keys
}

#[tokio::test]
async fn status_shape() {
    let (catalog, _, _) = seeded();
    let service = service(catalog);
    let (status, body) = get(&service, "/api/ui/status", &[]).await;
    assert_eq!(status, 200);
    assert_eq!(
        keys(&body),
        ["attention_count", "intake", "mount", "provider", "sync"]
    );
    assert_eq!(keys(&body["mount"]), ["path", "state"]);
    assert_eq!(body["mount"]["state"], "mounted");
    assert_eq!(
        keys(&body["provider"]),
        [
            "connections_in_use",
            "connections_max",
            "last_error",
            "providers",
            "servers",
            "state"
        ]
    );
    assert_eq!(keys(&body["intake"]), ["active", "pending", "state"]);
    assert_eq!(body["intake"]["state"], "running");
    assert_eq!(body["intake"]["pending"], 1);
    assert_eq!(body["sync"], json!({"enabled": false, "step": null}));
    // The unplayable title, and the pending job whose mtime is long past.
    assert_eq!(body["attention_count"], 2);
}

#[tokio::test]
async fn streams_shape() {
    let service = service(seeded().0);
    let (status, body) = get(&service, "/api/ui/streams", &[]).await;
    assert_eq!(status, 200);
    assert!(body.is_array());
}

#[tokio::test]
async fn queue_shape_and_filter() {
    let service = service(seeded().0);
    let (status, body) = get(&service, "/api/ui/queue", &[]).await;
    assert_eq!(status, 200);
    assert_eq!(body["total"], 2);
    let item = &body["items"][0];
    assert_eq!(
        keys(item),
        [
            "category",
            "id",
            "name",
            "progress",
            "reason",
            "result",
            "stage",
            "state",
            "updated_at"
        ]
    );
    let (_, queued) = get(&service, "/api/ui/queue", &[("state", "queued")]).await;
    assert_eq!(queued["total"], 1);
    assert_eq!(queued["items"][0]["name"], "B.1080p");
    assert_eq!(queued["items"][0]["stage"], "queued");
    let (status, _) = get(&service, "/api/ui/queue", &[("state", "bogus")]).await;
    assert_eq!(status, 400);
}

#[tokio::test]
async fn attention_shape() {
    let service = service(seeded().0);
    let (status, body) = get(&service, "/api/ui/attention", &[]).await;
    assert_eq!(status, 200);
    let item = &body[0];
    assert_eq!(keys(item), ["detail", "kind", "link", "since", "title"]);
    assert_eq!(item["kind"], "unplayable");
}

#[tokio::test]
async fn library_shape_and_filter() {
    let service = service(seeded().0);
    let (status, body) = get(&service, "/api/ui/library", &[]).await;
    assert_eq!(status, 200);
    assert_eq!(body["total"], 1);
    let item = &body["items"][0];
    assert_eq!(
        keys(item),
        [
            "health",
            "id",
            "last_audit_at",
            "path",
            "repair_state",
            "size"
        ]
    );
    assert_eq!(item["health"], "unplayable");
    let (_, none) = get(&service, "/api/ui/library", &[("health", "healthy")]).await;
    assert_eq!(none["total"], 0);
    let (status, _) = get(&service, "/api/ui/library", &[("health", "bogus")]).await;
    assert_eq!(status, 400);
}

#[tokio::test]
async fn sync_is_404_when_the_flag_is_off_and_present_when_on() {
    let off = service(seeded().0);
    assert_eq!(get(&off, "/api/ui/sync", &[]).await.0, 404);
    let on = service(seeded().0).with_sync_enabled(true);
    let (status, body) = get(&on, "/api/ui/sync", &[]).await;
    assert_eq!(status, 200);
    assert_eq!(body["enabled"], true);
}

#[tokio::test]
async fn pause_and_resume_keep_jobs_queued_not_failed() {
    let service = service(seeded().0);
    let (status, body) = call(&service, req("POST", "/api/ui/intake/pause", &[], None)).await;
    assert_eq!(status, 200);
    assert_eq!(body["state"], "paused");
    let (_, queued) = get(&service, "/api/ui/queue", &[("state", "queued")]).await;
    assert_eq!(queued["items"][0]["stage"], "paused");
    let (_, failed) = get(&service, "/api/ui/queue", &[("state", "failed")]).await;
    assert_eq!(failed["total"], 0);
    let (_, body) = call(&service, req("POST", "/api/ui/intake/resume", &[], None)).await;
    assert_eq!(body["state"], "running");
}

#[tokio::test]
async fn posts_need_post_and_a_same_origin_request() {
    let (catalog, ready, _) = seeded();
    let service = service(catalog);
    assert_eq!(get(&service, "/api/ui/intake/pause", &[]).await.0, 405);
    let foreign = req(
        "POST",
        "/api/ui/intake/pause",
        &[],
        Some("http://evil.example"),
    );
    assert_eq!(call(&service, foreign).await.0, 403);
    let same = req(
        "POST",
        "/api/ui/intake/pause",
        &[],
        Some("http://nzbvfs.local:8080"),
    );
    assert_eq!(call(&service, same).await.0, 200);

    let path = format!("/api/ui/library/{ready}/recheck");
    let (status, body) = call(&service, req("POST", &path, &[], None)).await;
    assert_eq!((status, body), (200, json!({"queued": true})));
    let (status, _) = call(
        &service,
        req("POST", "/api/ui/library/999/recheck", &[], None),
    )
    .await;
    assert_eq!(status, 404);
    assert_eq!(get(&service, "/api/ui/nope", &[]).await.0, 404);
}
