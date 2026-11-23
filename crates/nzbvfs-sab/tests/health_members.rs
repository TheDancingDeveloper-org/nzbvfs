//! `GET /api/health/members` (WI-4450, design §3.3), through the handler and
//! without a socket. The recorded response in arr-sync's fixtures is the
//! contract the other side reads: this test fails if the endpoint and that
//! recording drift apart. Set `NZBVFS_RECORD_FIXTURE=<path>` to write the
//! current response there instead.
//!
//! The API key is a fixture value and is never printed by a failing assertion.

use std::collections::BTreeMap;
use std::path::Path;
use std::sync::Arc;

use nzbvfs_catalog::{Catalog, NewMember};
use nzbvfs_engine::audit::{AuditStore, Health, HealthState};
use nzbvfs_engine::{
    ArticleError, ByteSource, Chunk, Container, Decoded, Engine, Layout, MemberLayout, MessageId,
    SegmentRef, SizeHint, VolumeLayout,
};
use nzbvfs_sab::{Category, Handler, PoolHealth, Request, Response, SabConfig, SabService};
use serde_json::{Value, json};

const API_KEY: &str = "fixture-api-key-not-a-secret";
const MOUNT: &str = "/mnt/nzbvfs";
const RECORDED: &str = "../../tools/arr-sync/tests/fixtures/nzbvfs/health_members.json";

/// The auditor's health checks are not exercised here; no article is served.
struct NoArticles;

impl ByteSource for NoArticles {
    async fn fetch(&self, _id: &MessageId, _hint: SizeHint) -> Result<Decoded, ArticleError> {
        Err(ArticleError::Missing { tried: Vec::new() })
    }
}

fn layout(name: &str, size: u64) -> Layout {
    Layout {
        version: 1,
        container: Container::Plain,
        members: vec![MemberLayout {
            name: name.into(),
            size,
            chunks: vec![Chunk {
                volume: 0,
                data_start: 0,
                len: size,
                iv: None,
            }],
        }],
        volumes: vec![VolumeLayout {
            name: name.into(),
            length: size,
            segments: vec![SegmentRef {
                message_id: "<fixture@nzbvfs.invalid>".into(),
                number: 1,
                encoded_bytes: size,
            }],
        }],
        parity: None,
        crypt: None,
    }
}

/// A ready member at a mount-relative catalogue path, as the FUSE tree holds
/// it, stored under the SAB name of its release (WI-4486).
fn ready(catalog: &Catalog, path: &str, release: &str) -> i64 {
    let name = path.rsplit('/').next().unwrap_or("member");
    let id = catalog
        .insert(
            &NewMember::new(path, b"nzb-bytes".to_vec(), 0, 1_000, 1).with_release_name(release),
        )
        .unwrap();
    catalog.mark_ready(id, &layout(name, 1_000), 1).unwrap();
    id
}

fn verdict(state: HealthState, checked: i64, full: i64) -> Health {
    Health {
        state,
        checked_at: Some(checked),
        full_checked_at: Some(full),
        next_due_at: checked + 7 * 86_400,
        next_full_at: full + 90 * 86_400,
        ..Health::unchecked()
    }
}

/// The three titles of the recorded response, plus one never-audited member
/// that must not be listed.
fn seeded() -> Catalog {
    let catalog = Catalog::open_in_memory().unwrap();

    let severance = ready(
        &catalog,
        "/library/Severance/Season 01/Severance - S01E01.mkv",
        "Severance.S01.1080p",
    );
    catalog
        .save(
            severance,
            &Health {
                segments_total: 6_854,
                segments_missing: 14,
                reason: Some("missing articles exceed PAR2 recovery".into()),
                consecutive_bad: 2,
                first_bad_at: Some(1_795_251_600),
                ..verdict(HealthState::Unplayable, 1_795_251_600, 1_795_251_600)
            },
        )
        .unwrap();

    let silo = ready(
        &catalog,
        "/library/Silo/Season 01/Silo - S01E01.mkv",
        "Silo.S01.1080p",
    );
    catalog
        .save(
            silo,
            &Health {
                clean_full_audits: 2,
                first_clean_at: Some(1_794_542_400),
                ..verdict(HealthState::Healthy, 1_795_251_600, 1_795_147_200)
            },
        )
        .unwrap();

    let foundation = ready(
        &catalog,
        "/library/Foundation (2021)/Season 01/Foundation - S01E01.mkv",
        "Foundation.S01.2160p",
    );
    catalog
        .save(
            foundation,
            &Health {
                segments_missing: 3,
                reason: Some("damaged PAR2 blocks within recovery".into()),
                ..verdict(HealthState::Degraded, 1_795_251_600, 1_795_251_600)
            },
        )
        .unwrap();

    ready(
        &catalog,
        "/library/Never Audited/Season 01/Never - S01E01.mkv",
        "Never.S01.1080p",
    );
    catalog
}

fn service(catalog: Catalog) -> SabService<NoArticles> {
    let engine = Arc::new(Engine::with_default_capacity(Arc::new(NoArticles)));
    SabService::new(
        SabConfig {
            api_key: API_KEY.into(),
            complete_dir: "/mnt/nzbvfs/complete".into(),
            mount_path: MOUNT.into(),
            categories: vec![Category::new("*", "")],
            pool: PoolHealth {
                servers: 1,
                state: "configured".into(),
            },
        },
        catalog,
        engine,
    )
}

fn get(query: &[(&str, &str)], key: Option<&str>) -> Request {
    let mut headers = BTreeMap::new();
    if let Some(key) = key {
        headers.insert("x-api-key".to_string(), key.to_string());
    }
    Request {
        method: "GET".into(),
        path: "/api/health/members".into(),
        query: query
            .iter()
            .map(|(name, value)| (name.to_string(), value.to_string()))
            .collect(),
        headers,
        body: Vec::new(),
    }
}

async fn call(service: &SabService<NoArticles>, request: Request) -> (u16, Value) {
    let Response { status, body, .. } = Handler::handle(service, request).await;
    (status, serde_json::from_slice(&body).expect("JSON body"))
}

#[tokio::test]
async fn the_key_is_required_in_the_header_or_the_query() {
    let service = service(seeded());
    let (status, _) = call(&service, get(&[], None)).await;
    assert_eq!(status, 401);
    let (status, _) = call(&service, get(&[], Some("not-the-key"))).await;
    assert_eq!(status, 401);
    let (status, body) = call(&service, get(&[], Some(API_KEY))).await;
    assert_eq!(status, 200);
    assert!(body["members"].is_array());
    let (status, _) = call(&service, get(&[("apikey", API_KEY)], None)).await;
    assert_eq!(status, 200);
}

#[tokio::test]
async fn members_carry_the_design_fields_with_absolute_paths() {
    let service = service(seeded());
    let (status, body) = call(&service, get(&[], Some(API_KEY))).await;
    assert_eq!(status, 200);
    assert_eq!(body["tripped"], json!(false));
    let members = body["members"].as_array().unwrap();
    // The never-audited member is not published.
    assert_eq!(members.len(), 3);
    let severance = members
        .iter()
        .find(|member| member["state"] == "unplayable")
        .unwrap();
    assert_eq!(
        severance["path"],
        "/mnt/nzbvfs/library/Severance/Season 01/Severance - S01E01.mkv"
    );
    assert_eq!(severance["confirmed"], json!(true));
    assert_eq!(severance["checked_at"], "2026-11-21T09:00:00Z");
    assert_eq!(severance["segments_missing"], json!(14));
    for member in members {
        let mut keys: Vec<&str> = member
            .as_object()
            .unwrap()
            .keys()
            .map(String::as_str)
            .collect();
        keys.sort_unstable();
        assert_eq!(
            keys,
            [
                "checked_at",
                "clean_full_audits",
                "confirmed",
                "first_clean_at",
                "full_checked_at",
                "path",
                "reason",
                "release",
                "segments_missing",
                "state",
            ]
        );
    }
}

#[tokio::test]
async fn state_and_since_filter_the_list_and_bad_values_are_refused() {
    let service = service(seeded());
    let (_, body) = call(&service, get(&[("state", "healthy")], Some(API_KEY))).await;
    let paths: Vec<&str> = body["members"]
        .as_array()
        .unwrap()
        .iter()
        .map(|member| member["path"].as_str().unwrap())
        .collect();
    assert_eq!(
        paths,
        ["/mnt/nzbvfs/library/Silo/Season 01/Silo - S01E01.mkv"]
    );

    // 2026-11-21T00:00:00Z: only the rows checked that morning or later.
    let (_, body) = call(&service, get(&[("since", "1795219200")], Some(API_KEY))).await;
    assert_eq!(body["members"].as_array().unwrap().len(), 3);
    let (_, body) = call(&service, get(&[("since", "1795251601")], Some(API_KEY))).await;
    assert_eq!(body["members"].as_array().unwrap().len(), 0);

    let (status, _) = call(&service, get(&[("state", "broken")], Some(API_KEY))).await;
    assert_eq!(status, 400);
    let (status, _) = call(&service, get(&[("since", "yesterday")], Some(API_KEY))).await;
    assert_eq!(status, 400);
}

#[tokio::test]
async fn the_unrecoverable_state_is_a_valid_filter() {
    let catalog = seeded();
    let lost = ready(
        &catalog,
        "/library/Lost/Season 01/Lost - S01E01.mkv",
        "Lost.S01.1080p",
    );
    catalog
        .save(
            lost,
            &Health {
                reason: Some("unrecoverable".into()),
                ..verdict(HealthState::Unrecoverable, 1_795_251_600, 1_795_251_600)
            },
        )
        .unwrap();
    let service = service(catalog);
    let (status, body) = call(&service, get(&[("state", "unrecoverable")], Some(API_KEY))).await;
    assert_eq!(status, 200);
    let members = body["members"].as_array().unwrap();
    assert_eq!(members.len(), 1);
    assert_eq!(members[0]["state"], "unrecoverable");
    assert_eq!(
        members[0]["path"],
        "/mnt/nzbvfs/library/Lost/Season 01/Lost - S01E01.mkv"
    );
}

#[tokio::test]
async fn a_tripped_breaker_is_published() {
    let catalog = seeded();
    catalog.trip_breaker(1).unwrap();
    let (_, body) = call(&service(catalog), get(&[], Some(API_KEY))).await;
    assert_eq!(body["tripped"], json!(true));
}

#[tokio::test]
async fn metrics_expose_the_audit_gauges() {
    let service = service(seeded());
    let response = Handler::handle(
        &service,
        Request {
            method: "GET".into(),
            path: "/metrics".into(),
            query: Vec::new(),
            headers: BTreeMap::new(),
            body: Vec::new(),
        },
    )
    .await;
    let text = String::from_utf8(response.body).unwrap();
    assert!(text.contains("nzbvfs_audit_members{state=\"unplayable\"} 1"));
    assert!(text.contains("nzbvfs_audit_members{state=\"healthy\"} 1"));
    assert!(text.contains("nzbvfs_audit_members{state=\"suspect\"} 0"));
    assert!(text.contains("nzbvfs_audit_checks_total{outcome=\"missing\"}"));
    assert!(text.contains("nzbvfs_audit_tripped 0"));
    assert!(text.contains("nzbvfs_audit_queue_length"));
    assert!(text.contains("nzbvfs_audit_coverage"));
    assert!(text.contains("nzbvfs_audit_articles_checked_total "));
    assert!(text.contains("nzbvfs_audit_backfill_releases{state=\"done\"} "));
    assert!(text.contains("nzbvfs_audit_backfill_releases{state=\"total\"} "));
}

#[tokio::test]
async fn the_response_is_the_recorded_fixture_arr_sync_reads() {
    let service = service(seeded());
    let (status, body) = call(&service, get(&[], Some(API_KEY))).await;
    assert_eq!(status, 200);
    let recorded = Path::new(env!("CARGO_MANIFEST_DIR")).join(RECORDED);
    if let Some(target) = std::env::var_os("NZBVFS_RECORD_FIXTURE") {
        let text = serde_json::to_string_pretty(&body).unwrap() + "\n";
        std::fs::write(target, text).unwrap();
        return;
    }
    let fixture: Value =
        serde_json::from_str(&std::fs::read_to_string(&recorded).unwrap()).unwrap();
    assert_eq!(body, fixture, "endpoint and recorded fixture differ");
}
