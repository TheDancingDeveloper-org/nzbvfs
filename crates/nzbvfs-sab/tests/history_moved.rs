//! History storage for jobs whose files moved (WI-4513). Sonarr imports by
//! moving the files into /library; a history slot must then either keep the
//! storage dir fixed at intake or disappear, never name a directory that does
//! not exist (Sonarr retries "No files found are eligible for import" forever).

use std::collections::BTreeMap;
use std::sync::Arc;

use nzbvfs_catalog::{Catalog, NewMember, ReleaseOrigin};
use nzbvfs_engine::{
    ArticleError, ByteSource, Chunk, Container, Decoded, Engine, Layout, MemberLayout, MessageId,
    SegmentRef, SizeHint, VolumeLayout,
};
use nzbvfs_sab::{Category, Handler, PoolHealth, Request, Response, SabConfig, SabService};
use serde_json::Value;

const API_KEY: &str = "fixture-api-key-not-a-secret";
const MOUNT: &str = "/mnt/nzbvfs";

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

/// Layout with one plain member per name.
fn layout_of(names: &[&str]) -> Layout {
    let mut one = layout(names[0], 1_000);
    for name in &names[1..] {
        one.members.extend(layout(name, 1_000).members);
    }
    one
}

const STORAGE: &str = "/mnt/nzbvfs/complete/tv/Landman.S01E01.1080p";

/// A completed job the way intake and `publish_release` leave it: pending row
/// first, then every member at its place under the release directory.
fn completed_job(catalog: &Catalog, nzo: &str, release: &str, names: &[&str], store: bool) {
    let dir = format!("/complete/tv/{release}");
    let mut row = NewMember::new(format!("{dir}/.nzo-{nzo}"), b"nzb".to_vec(), 0, 1_000, 1)
        .with_sab_nzo_id(nzo)
        .with_category("tv")
        .with_release_name(release);
    if store {
        row = row.with_storage_dir(format!("/mnt/nzbvfs/complete/tv/{release}"));
    }
    let id = catalog.insert(&row).unwrap();
    let paths: Vec<String> = names.iter().map(|n| format!("{dir}/{n}")).collect();
    let stored = if store {
        format!("/mnt/nzbvfs/complete/tv/{release}")
    } else {
        String::new()
    };
    catalog
        .publish_release(
            id,
            ReleaseOrigin {
                nzo_id: nzo,
                nzb_blob: b"nzb",
                category: "tv",
                release_name: release,
                storage_dir: &stored,
            },
            &paths,
            &layout_of(names),
            2,
        )
        .unwrap();
}

fn service(catalog: Catalog) -> SabService<NoArticles> {
    let engine = Arc::new(Engine::with_default_capacity(Arc::new(NoArticles)));
    SabService::new(
        SabConfig {
            api_key: API_KEY.into(),
            complete_dir: "/mnt/nzbvfs/complete".into(),
            mount_path: MOUNT.into(),
            categories: vec![Category::new("*", ""), Category::new("tv", "tv")],
            pool: PoolHealth {
                servers: 1,
                state: "configured".into(),
            },
        },
        catalog,
        engine,
    )
}

async fn slots(service: &SabService<NoArticles>) -> Vec<Value> {
    let request = Request {
        method: "GET".into(),
        path: "/api".into(),
        query: [("mode", "history"), ("output", "json"), ("apikey", API_KEY)]
            .iter()
            .map(|(n, v)| (n.to_string(), v.to_string()))
            .collect(),
        headers: BTreeMap::new(),
        body: Vec::new(),
    };
    let Response { body, .. } = Handler::handle(service, request).await;
    let value: Value = serde_json::from_slice(&body).expect("JSON body");
    value["history"]["slots"]
        .as_array()
        .cloned()
        .unwrap_or_default()
}

fn move_to_library(catalog: &Catalog, release: &str, name: &str) {
    catalog
        .rename(
            &format!("/complete/tv/{release}/{name}"),
            &format!("/library/Landman/Season 1/{name}"),
        )
        .unwrap_or_else(|e| panic!("rename: {e}"));
}

#[tokio::test]
async fn an_unmoved_job_reports_its_stored_storage_dir() {
    let catalog = Catalog::open_in_memory().unwrap();
    completed_job(&catalog, "n1", "Landman.S01E01.1080p", &["a.mkv"], true);
    let service = service(catalog);
    let slots = slots(&service).await;
    assert_eq!(slots.len(), 1);
    assert_eq!(slots[0]["storage"], STORAGE);
    assert_eq!(slots[0]["status"], "Completed");
}

#[tokio::test]
async fn a_job_whose_files_all_moved_leaves_history_instead_of_naming_a_missing_dir() {
    let catalog = Catalog::open_in_memory().unwrap();
    completed_job(&catalog, "n1", "Landman.S01E01.1080p", &["a.mkv"], true);
    move_to_library(&catalog, "Landman.S01E01.1080p", "a.mkv");
    let service = service(catalog);
    let slots = slots(&service).await;
    assert!(
        slots.is_empty(),
        "an imported job is gone from history, as in SABnzbd: {slots:?}"
    );
}

#[tokio::test]
async fn a_legacy_row_without_storage_dir_is_hidden_once_moved_and_derived_before() {
    let catalog = Catalog::open_in_memory().unwrap();
    completed_job(&catalog, "old1", "Old.S01.1080p", &["a.mkv"], false);
    completed_job(&catalog, "old2", "Gone.S01.1080p", &["b.mkv"], false);
    move_to_library(&catalog, "Gone.S01.1080p", "b.mkv");
    let service = service(catalog);
    let slots = slots(&service).await;
    assert_eq!(slots.len(), 1);
    assert_eq!(slots[0]["nzo_id"], "old1");
    assert_eq!(slots[0]["storage"], "/mnt/nzbvfs/complete/tv/Old.S01.1080p");
}

#[tokio::test]
async fn a_partly_imported_pack_keeps_the_stored_dir_never_season_n() {
    let catalog = Catalog::open_in_memory().unwrap();
    completed_job(
        &catalog,
        "n1",
        "Landman.S01E01.1080p",
        &["a.mkv", "b.mkv"],
        true,
    );
    move_to_library(&catalog, "Landman.S01E01.1080p", "a.mkv");
    let service = service(catalog);
    let slots = slots(&service).await;
    assert_eq!(slots.len(), 1, "b.mkv still waits for import");
    assert_eq!(slots[0]["storage"], STORAGE);
    assert_eq!(slots[0]["name"], "Landman.S01E01.1080p");
}
