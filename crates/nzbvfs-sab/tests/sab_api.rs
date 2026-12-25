//! T12/T13 and the N7 wire contract, over real HTTP and the in-process NNTP
//! fixture. Nothing here leaves the process: the articles come from
//! `nzbvfs-fixture`'s mock server and the client speaks to a loopback socket.
//!
//! The API key is a fixture value and is never printed by a failing assertion:
//! responses are compared field by field, never dumped whole.

use std::collections::BTreeSet;
use std::fs;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use atlas::config::UsenetServer;
use nzbvfs_article::{
    ArticleError, ArticleSource, AtlasArticleSource, Decoded, SizeHint, SourceConfig,
};
use nzbvfs_catalog::{Catalog, State};
use nzbvfs_engine::audit::AuditStore as _;
use nzbvfs_engine::{
    ByteSource, Chunk, Container, Engine, Layout, MemberLayout, MessageId, NullRepairSink,
    RepairPolicy, SegmentRef, VolumeLayout,
};
use nzbvfs_fixture::fixture::{FixtureKind, FixtureOptions, generate};
use nzbvfs_fixture::nntp::{MockNntpServer, MockServerConfig};
use nzbvfs_sab::{
    CacheHealth, Category, Handler, PoolHealth, Request, Response, SabConfig, SabService, VERSION,
};
use serde_json::{Value, json};

const API_KEY: &str = "fixture-api-key-not-a-secret";
const COMPLETE_DIR: &str = "/complete";
const MEDIA: &str = "Episode.S01E01.mkv";

/// A mount check handed to the service; see `SabService::with_mount_probe`.
type MountProbeFn = Arc<dyn Fn(&Path) -> bool + Send + Sync>;

// ---------------------------------------------------------------- fixture IO

fn media_bytes(len: usize) -> Vec<u8> {
    (0..len)
        .map(|n| {
            let mixed = n
                .wrapping_mul(2_654_435_761)
                .rotate_left(13)
                .wrapping_add(n >> 3);
            (mixed >> 11) as u8
        })
        .collect()
}

fn server_config(port: u16) -> UsenetServer {
    let mut server = UsenetServer::new("127.0.0.1", "fixture", "fixture", port);
    server.ssl = Some(false);
    server.compress = Some(false);
    server.connections = Some(2);
    server.priority = 1;
    server
}

/// A fixture release plus the mock provider that serves it.
struct FixtureRelease {
    _tmp: tempfile::TempDir,
    server: MockNntpServer,
    nzb: Vec<u8>,
    total_bytes: u64,
}

async fn fixture_release(missing: bool) -> FixtureRelease {
    fixture_release_kind(FixtureKind::Plain, missing).await
}

async fn fixture_release_kind(kind: FixtureKind, missing: bool) -> FixtureRelease {
    let tmp = tempfile::tempdir().unwrap();
    let media = tmp.path().join(MEDIA);
    let data = media_bytes(200 * 1024);
    fs::write(&media, &data).unwrap();
    let fixture = generate(
        &media,
        &tmp.path().join("fixture"),
        &FixtureOptions {
            kinds: vec![kind],
            ..Default::default()
        },
    )
    .unwrap();
    let release = fixture.release(kind).unwrap();
    let nzb = fs::read(&release.nzb).unwrap();
    let total_bytes = data.len() as u64;

    let config = if missing {
        MockServerConfig::default().missing(fixture.article_ids.iter().cloned())
    } else {
        MockServerConfig::default()
    };
    let server = MockNntpServer::start(fixture.store.clone(), config)
        .await
        .unwrap();

    FixtureRelease {
        _tmp: tmp,
        server,
        nzb,
        total_bytes,
    }
}

// ---------------------------------------------------------------- the source

/// Wraps the real article source behind a gate, so a test can observe the
/// `pending` state of an `addfile` deterministically instead of racing a
/// 200 KiB open.
struct GateSource {
    inner: Arc<AtlasArticleSource>,
    gate: Arc<tokio::sync::Semaphore>,
    /// `Some`: STAT answers Missing for these message-ids and Present for the
    /// rest. `None`: the source cannot STAT (Unknown), as before WI-4506.
    missing: Option<std::collections::HashSet<String>>,
    /// WI-4519: this many fetches answer a transient `Timeout` (a busy
    /// provider) before the real source is asked.
    transient: Arc<std::sync::atomic::AtomicUsize>,
}

impl ByteSource for GateSource {
    async fn fetch(&self, id: &MessageId, hint: SizeHint) -> Result<Decoded, ArticleError> {
        use std::sync::atomic::Ordering;
        if self
            .transient
            .try_update(Ordering::SeqCst, Ordering::SeqCst, |n| n.checked_sub(1))
            .is_ok()
        {
            return Err(ArticleError::Timeout);
        }
        let _permit = self.gate.clone().acquire_owned().await.expect("gate open");
        ArticleSource::fetch(self.inner.as_ref(), id, hint).await
    }

    async fn exists(&self, id: &MessageId) -> nzbvfs_engine::Presence {
        match &self.missing {
            Some(missing) if missing.contains(id.as_str()) => nzbvfs_engine::Presence::Missing {
                tried: vec!["fake".into()],
            },
            Some(_) => nzbvfs_engine::Presence::Present,
            None => nzbvfs_engine::Presence::Unknown(ArticleError::Timeout),
        }
    }
}

// --------------------------------------------------------------- the server

struct Harness {
    addr: SocketAddr,
    service: Arc<SabService<GateSource>>,
    catalog: Catalog,
    _tmp: tempfile::TempDir,
    _server_task: tokio::task::JoinHandle<()>,
    _nntp: MockNntpServer,
}

async fn start_service(
    fixture: FixtureRelease,
    gate: Arc<tokio::sync::Semaphore>,
    cache: Option<CacheHealth>,
    mount: PathBuf,
) -> Harness {
    start_service_with_complete_dir(fixture, gate, cache, mount, COMPLETE_DIR, None).await
}

async fn start_service_with_complete_dir(
    fixture: FixtureRelease,
    gate: Arc<tokio::sync::Semaphore>,
    cache: Option<CacheHealth>,
    mount: PathBuf,
    complete_dir: &str,
    mount_probe: Option<MountProbeFn>,
) -> Harness {
    start_service_stat(
        fixture,
        gate,
        cache,
        mount,
        complete_dir,
        mount_probe,
        None,
        Default::default(),
    )
    .await
}

#[allow(clippy::too_many_arguments)]
async fn start_service_stat(
    fixture: FixtureRelease,
    gate: Arc<tokio::sync::Semaphore>,
    cache: Option<CacheHealth>,
    mount: PathBuf,
    complete_dir: &str,
    mount_probe: Option<MountProbeFn>,
    missing: Option<std::collections::HashSet<String>>,
    transient: Arc<std::sync::atomic::AtomicUsize>,
) -> Harness {
    start_service_repair(
        fixture,
        gate,
        cache,
        mount,
        complete_dir,
        mount_probe,
        missing,
        transient,
        false,
    )
    .await
}

/// [`start_service_stat`] with PAR2 repair on or off. Repair on makes intake
/// discover the PAR2 set, so the intake check samples.
#[allow(clippy::too_many_arguments)]
async fn start_service_repair(
    fixture: FixtureRelease,
    gate: Arc<tokio::sync::Semaphore>,
    cache: Option<CacheHealth>,
    mount: PathBuf,
    complete_dir: &str,
    mount_probe: Option<MountProbeFn>,
    missing: Option<std::collections::HashSet<String>>,
    transient: Arc<std::sync::atomic::AtomicUsize>,
    repair: bool,
) -> Harness {
    let tmp = tempfile::tempdir().unwrap();
    fs::create_dir_all(tmp.path().join("complete/tv")).unwrap();
    let catalog = Catalog::open(tmp.path().join("catalogue.sqlite")).unwrap();

    let source = Arc::new(AtlasArticleSource::with_config(
        &[server_config(fixture.server.port())],
        SourceConfig::default(),
    ));
    let gated = Arc::new(GateSource {
        inner: source,
        gate,
        missing,
        transient,
    });
    let engine = Arc::new(if repair {
        let policy = RepairPolicy::new(64, Duration::from_secs(10), Arc::new(NullRepairSink));
        Engine::with_repair(gated, 8, policy)
    } else {
        Engine::with_default_capacity(gated)
    });

    let service = SabService::new(
        SabConfig {
            api_key: API_KEY.into(),
            complete_dir: complete_dir.into(),
            mount_path: mount,
            categories: vec![
                Category::new("*", ""),
                Category::new("tv", "tv"),
                Category::new("movies", "movies"),
            ],
            pool: PoolHealth {
                servers: 1,
                state: "configured".into(),
            },
        },
        catalog.clone(),
        engine,
    );
    // WI-4520: back-off in milliseconds, not seconds.
    let service = service.with_open_retry_base(Duration::from_millis(10));
    let service = match cache {
        Some(cache) => service.with_cache_probe(Arc::new(move || cache)),
        None => service,
    };
    let service = match mount_probe {
        // An injected probe may hang on purpose; time it out in milliseconds.
        Some(probe) => service
            .with_mount_probe(probe)
            .with_mount_probe_timeout(Duration::from_millis(200)),
        None => service,
    };
    let service = Arc::new(service);
    let served = service.clone();

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let _server_task = tokio::spawn(async move {
        let _ = served.serve(listener).await;
    });

    Harness {
        addr,
        service,
        catalog,
        _tmp: tmp,
        _server_task,
        _nntp: fixture.server,
    }
}

// --------------------------------------------------------------- HTTP client

struct Reply {
    status: u16,
    content_type: String,
    body: Vec<u8>,
}

impl Reply {
    fn json(&self) -> Value {
        serde_json::from_slice(&self.body)
            .unwrap_or_else(|error| panic!("response is not JSON: {error}"))
    }

    fn text(&self) -> String {
        String::from_utf8_lossy(&self.body).into_owned()
    }
}

async fn http(
    addr: SocketAddr,
    method: &str,
    target: &str,
    headers: &[(&str, String)],
    body: &[u8],
) -> Reply {
    tokio::time::timeout(
        Duration::from_secs(10),
        http_inner(addr, method, target, headers, body),
    )
    .await
    .unwrap_or_else(|_| panic!("{method} {target} timed out"))
}

async fn http_inner(
    addr: SocketAddr,
    method: &str,
    target: &str,
    headers: &[(&str, String)],
    body: &[u8],
) -> Reply {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    let mut stream = tokio::net::TcpStream::connect(addr).await.unwrap();
    let mut head = format!(
        "{method} {target} HTTP/1.1\r\nHost: nzbvfs.test\r\nConnection: close\r\nContent-Length: {}\r\n",
        body.len()
    );
    for (name, value) in headers {
        head.push_str(&format!("{name}: {value}\r\n"));
    }
    head.push_str("\r\n");
    stream.write_all(head.as_bytes()).await.unwrap();
    stream.write_all(body).await.unwrap();
    stream.flush().await.unwrap();

    let mut raw = Vec::new();
    stream.read_to_end(&mut raw).await.unwrap();
    let split = raw
        .windows(4)
        .position(|window| window == b"\r\n\r\n")
        .expect("response head");
    let head = std::str::from_utf8(&raw[..split]).unwrap().to_string();
    let mut lines = head.split("\r\n");
    let status = lines
        .next()
        .unwrap()
        .split(' ')
        .nth(1)
        .unwrap()
        .parse::<u16>()
        .unwrap();
    let content_type = lines
        .find_map(|line| line.strip_prefix("Content-Type: "))
        .unwrap_or("")
        .to_string();
    Reply {
        status,
        content_type,
        body: raw[split + 4..].to_vec(),
    }
}

/// A Sonarr-shaped call: `/api?mode=...&apikey=...&output=json`, with the
/// suffix params last, as `SabnzbdProxy.BuildRequest` emits them.
async fn api(addr: SocketAddr, query: &str) -> Reply {
    let target = format!("/api?{query}&apikey={API_KEY}&output=json");
    http(
        addr,
        "GET",
        &target,
        &[("Accept", "application/json".into())],
        &[],
    )
    .await
}

fn multipart_body(boundary: &str, filename: &str, nzb: &[u8]) -> Vec<u8> {
    let mut body = Vec::new();
    body.extend_from_slice(format!("--{boundary}\r\n").as_bytes());
    body.extend_from_slice(
        format!(
            "Content-Disposition: form-data; name=\"name\"; filename=\"{filename}\"\r\n\
             Content-Type: application/x-nzb\r\n\r\n"
        )
        .as_bytes(),
    );
    body.extend_from_slice(nzb);
    body.extend_from_slice(format!("\r\n--{boundary}--\r\n").as_bytes());
    body
}

async fn wait_for_history(addr: SocketAddr, nzo_id: &str, wanted: &str) -> Value {
    for _ in 0..600 {
        let reply = api(addr, "mode=history&start=0&limit=60").await;
        let body = reply.json();
        if let Some(slot) = body["history"]["slots"]
            .as_array()
            .and_then(|slots| slots.iter().find(|slot| slot["nzo_id"] == nzo_id))
            && slot["status"] == wanted
        {
            return slot.clone();
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    panic!("history never reported {wanted} for the job");
}

// ------------------------------------------------------------------- helpers

fn completed_layout(size: u64) -> Layout {
    Layout {
        version: 1,
        container: Container::Plain,
        members: vec![MemberLayout {
            name: MEDIA.into(),
            size,
            chunks: vec![Chunk {
                volume: 0,
                data_start: 0,
                len: size,
                iv: None,
            }],
        }],
        volumes: vec![VolumeLayout {
            name: MEDIA.into(),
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

fn ids_of(value: &Value) -> Vec<String> {
    value["slots"]
        .as_array()
        .map(|slots| {
            slots
                .iter()
                .filter_map(|slot| slot["nzo_id"].as_str().map(str::to_string))
                .collect()
        })
        .unwrap_or_default()
}

async fn addfile(addr: SocketAddr, filename: &str, nzb: &[u8], category: &str) -> String {
    let boundary = "----nzbvfsFixtureBoundary";
    let body = multipart_body(boundary, filename, nzb);
    let target =
        format!("/api?mode=addfile&cat={category}&priority=-100&apikey={API_KEY}&output=json");
    let reply = http(
        addr,
        "POST",
        &target,
        &[
            ("Accept", "application/json".into()),
            (
                "Content-Type",
                format!("multipart/form-data; boundary={boundary}"),
            ),
        ],
        &body,
    )
    .await;
    assert_eq!(reply.status, 200);
    let body = reply.json();
    let ids = body["nzo_ids"].as_array().expect("nzo_ids is an array");
    assert_eq!(ids.len(), 1, "one NZB per addfile");
    let id = ids[0].as_str().expect("nzo_ids entry is a string");
    assert!(!id.is_empty());
    id.to_string()
}

fn open_gate() -> Arc<tokio::sync::Semaphore> {
    Arc::new(tokio::sync::Semaphore::new(0))
}

/// Opens the gate on drop, including on a panicked assertion, so the runtime
/// can shut down instead of waiting for a parked blocking task.
struct GateReleaser(Arc<tokio::sync::Semaphore>);

impl Drop for GateReleaser {
    fn drop(&mut self) {
        self.0.add_permits(1_000_000);
    }
}

// --------------------------------------------------------------------- T12

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn t12_version_is_json_and_xml() {
    let fixture = fixture_release(false).await;
    let harness = start_service(
        fixture,
        open_gate(),
        None,
        tempfile::tempdir().unwrap().path().to_path_buf(),
    )
    .await;

    let json = api(harness.addr, "mode=version").await;
    assert_eq!(json.status, 200);
    assert_eq!(json.json()["version"], VERSION);

    // The default output (no output=, no JSON Accept) is SAB's legacy XML.
    let xml = http(harness.addr, "GET", "/api?mode=version", &[], &[]).await;
    assert_eq!(xml.status, 200);
    assert!(xml.content_type.starts_with("text/xml"));
    let xml = xml.text();
    assert!(xml.starts_with("<?xml"), "SAB XML declaration");
    assert!(xml.contains(&format!("<version>{VERSION}</version>")));

    // An explicit output=xml behaves identically to the default.
    let explicit = http(
        harness.addr,
        "GET",
        "/api?mode=version&output=xml",
        &[],
        &[],
    )
    .await;
    assert!(explicit.text().contains("<version>"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn t12_apikey_failure_is_sab_json_not_http_401() {
    let fixture = fixture_release(false).await;
    let harness = start_service(
        fixture,
        open_gate(),
        None,
        tempfile::tempdir().unwrap().path().to_path_buf(),
    )
    .await;

    let wrong = http(
        harness.addr,
        "GET",
        "/api?mode=queue&apikey=wrong-key&output=json",
        &[("Accept", "application/json".into())],
        &[],
    )
    .await;
    assert_eq!(wrong.status, 200, "SAB answers errors with HTTP 200");
    let body = wrong.json();
    assert_eq!(body["status"], false);
    assert_eq!(body["error"], "API Key Incorrect");

    let missing = http(
        harness.addr,
        "GET",
        "/api?mode=queue&output=json",
        &[("Accept", "application/json".into())],
        &[],
    )
    .await;
    assert_eq!(missing.status, 200);
    assert_eq!(missing.json()["error"], "API Key Required");

    // The same error in XML for a client that asked for XML.
    let xml = http(
        harness.addr,
        "GET",
        "/api?mode=queue&apikey=wrong-key&output=xml",
        &[],
        &[],
    )
    .await;
    assert_eq!(xml.status, 200);
    assert!(xml.text().contains("API Key Incorrect"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn t12_addfile_pending_queue_then_completed_history() {
    let fixture = fixture_release(false).await;
    // `addfile` names the job from the uploaded filename, which is what
    // Sonarr cleans from the release title.
    let expected_release = "Show.S01E01.1080p-GROUP".to_string();
    let total_bytes = fixture.total_bytes;
    let nzb = fixture.nzb.clone();
    let nzb_total = nzbvfs_nzb::Nzb::parse_bytes(&nzb).unwrap().total_bytes();
    let gate = open_gate();
    let _release_on_drop = GateReleaser(gate.clone());
    let harness = start_service(
        fixture,
        gate.clone(),
        None,
        tempfile::tempdir().unwrap().path().to_path_buf(),
    )
    .await;

    let nzo_id = addfile(harness.addr, "Show.S01E01.1080p-GROUP.nzb", &nzb, "tv").await;

    // The open is held at the gate: the job must be a `Downloading` queue slot
    // with megabytes computed from the NZB, and no history entry yet.
    let queue = api(harness.addr, "mode=queue&start=0&limit=0").await.json();
    let slots = queue["queue"]["slots"].as_array().unwrap();
    let slot = slots
        .iter()
        .find(|slot| slot["nzo_id"] == nzo_id.as_str())
        .expect("the pending job is in the queue");
    assert_eq!(slot["status"], "Downloading");
    assert_eq!(slot["cat"], "tv");
    assert_eq!(slot["filename"], "Show.S01E01.1080p-GROUP");
    let mb: f64 = slot["mb"].as_str().unwrap().parse().unwrap();
    let mbleft: f64 = slot["mbleft"].as_str().unwrap().parse().unwrap();
    assert!(
        (mb - nzb_total as f64 / (1024.0 * 1024.0)).abs() < 0.01,
        "queue mb is the whole NZB, PAR2 included"
    );
    assert_eq!(mb, mbleft);

    let pending_history = api(harness.addr, "mode=history&start=0&limit=60")
        .await
        .json();
    assert_eq!(
        pending_history["history"]["slots"]
            .as_array()
            .unwrap()
            .len(),
        0
    );

    // Open the gate and wait for the background `Engine::open` to publish.
    gate.add_permits(1);
    let slot = wait_for_history(harness.addr, &nzo_id, "Completed").await;
    assert_eq!(slot["category"], "tv");
    let expected_storage = format!("{COMPLETE_DIR}/tv/{expected_release}");
    assert_eq!(slot["storage"], expected_storage);
    assert_eq!(slot["name"], expected_release);
    assert_eq!(slot["bytes"], total_bytes);
    assert_eq!(slot["fail_message"], "");

    // The catalogue holds the published member under the design's path, not
    // the pending marker.
    let rows = harness.catalog.members_for_nzo(&nzo_id).unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].state, State::Ready);
    assert_eq!(rows[0].path, format!("{expected_storage}/{MEDIA}"));
    assert!(rows[0].path != format!("{expected_storage}/.nzo-{nzo_id}"));

    // And the queue is empty again.
    let queue = api(harness.addr, "mode=queue&start=0&limit=0").await.json();
    assert_eq!(queue["queue"]["slots"].as_array().unwrap().len(), 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn t12_failed_open_reports_failed_with_reason() {
    let fixture = fixture_release(true).await;
    let nzb = fixture.nzb.clone();
    let total_bytes = nzbvfs_nzb::Nzb::parse_bytes(&nzb).unwrap().total_bytes();
    let gate = Arc::new(tokio::sync::Semaphore::new(1));
    let _release_on_drop = GateReleaser(gate.clone());
    let harness = start_service(
        fixture,
        gate.clone(),
        None,
        tempfile::tempdir().unwrap().path().to_path_buf(),
    )
    .await;

    let nzo_id = addfile(harness.addr, "Show.S01E02.1080p-GROUP.nzb", &nzb, "tv").await;
    let slot = wait_for_history(harness.addr, &nzo_id, "Failed").await;
    assert_eq!(slot["status"], "Failed");
    assert!(
        slot["fail_message"].as_str().is_some_and(|m| !m.is_empty()),
        "a failed job carries a reason Sonarr blocklists on"
    );
    assert_eq!(slot["bytes"], total_bytes);
    assert_eq!(
        slot["storage"],
        format!("{COMPLETE_DIR}/tv/Show.S01E02.1080p-GROUP")
    );

    let rows = harness.catalog.members_for_nzo(&nzo_id).unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].state, State::Failed);
    assert!(rows[0].error.as_deref().is_some_and(|e| !e.is_empty()));
}

// ------------------------------------------------------------------ WI-4506

fn nzb_message_ids(nzb: &[u8]) -> Vec<String> {
    let text = String::from_utf8_lossy(nzb);
    let mut ids = Vec::new();
    let mut rest = text.as_ref();
    while let Some(start) = rest.find("<segment ") {
        let after = &rest[start..];
        let open = after.find('>').unwrap() + 1;
        let close = after.find("</segment>").unwrap();
        ids.push(
            after[open..close]
                .trim()
                .replace("&lt;", "<")
                .replace("&gt;", ">"),
        );
        rest = &after[close + 10..];
    }
    ids
}

#[tokio::test]
async fn intake_check_fails_an_unrecoverable_job_and_publishes_nothing() {
    let fixture = fixture_release(false).await;
    let nzb = fixture.nzb.clone();
    let ids = nzb_message_ids(&nzb);
    assert!(!ids.is_empty());
    // Every article: no data and no recovery blocks survive.
    let missing: std::collections::HashSet<String> = ids.iter().cloned().collect();
    let harness = start_service_stat(
        fixture,
        Arc::new(tokio::sync::Semaphore::new(1 << 20)),
        None,
        tempfile::tempdir().unwrap().path().to_path_buf(),
        COMPLETE_DIR,
        None,
        Some(missing),
        Default::default(),
    )
    .await;

    let nzo_id = addfile(harness.addr, "Show.S01E03.1080p-GROUP.nzb", &nzb, "tv").await;
    // What Sonarr polls: history filtered to this job.
    let slot = wait_for_history(harness.addr, &nzo_id, "Failed").await;
    assert_eq!(slot["status"], "Failed");
    let message = slot["fail_message"].as_str().unwrap();
    assert!(
        message.contains("articles missing") && message.contains("recoverable"),
        "{message}"
    );
    let rows = harness.catalog.members_for_nzo(&nzo_id).unwrap();
    assert!(
        rows.iter().all(|row| row.state == State::Failed),
        "nothing is published"
    );
}

#[tokio::test]
async fn intake_check_completes_a_whole_release_and_records_it_healthy() {
    let fixture = fixture_release(false).await;
    let nzb = fixture.nzb.clone();
    let harness = start_service_stat(
        fixture,
        Arc::new(tokio::sync::Semaphore::new(1 << 20)),
        None,
        tempfile::tempdir().unwrap().path().to_path_buf(),
        COMPLETE_DIR,
        None,
        Some(Default::default()),
        Default::default(),
    )
    .await;
    let nzo_id = addfile(harness.addr, "Show.S01E04.1080p-GROUP.nzb", &nzb, "tv").await;
    let slot = wait_for_history(harness.addr, &nzo_id, "Completed").await;
    assert_eq!(slot["status"], "Completed");
    let rows = harness.catalog.members_for_nzo(&nzo_id).unwrap();
    assert!(rows.iter().all(|row| row.state == State::Ready));
    for row in rows {
        let health = wait_for_health(&harness.catalog, row.id).await;
        assert_eq!(health.state.as_str(), "healthy");
    }
}

/// A sampled clean pass at intake is a sample check, not a full audit
/// (WI-4512): the member stays due for a full audit.
#[tokio::test]
async fn sampled_intake_pass_is_not_recorded_as_a_full_audit() {
    let fixture = fixture_release_kind(FixtureKind::Rar5, false).await;
    let nzb = fixture.nzb.clone();
    let harness = start_service_repair(
        fixture,
        Arc::new(tokio::sync::Semaphore::new(1 << 20)),
        None,
        tempfile::tempdir().unwrap().path().to_path_buf(),
        COMPLETE_DIR,
        None,
        Some(Default::default()),
        Default::default(),
        true,
    )
    .await;
    let nzo_id = addfile(harness.addr, "Show.S01E05.1080p-GROUP.nzb", &nzb, "tv").await;
    wait_for_history(harness.addr, &nzo_id, "Completed").await;
    let rows = harness.catalog.members_for_nzo(&nzo_id).unwrap();
    assert!(!rows.is_empty());
    for row in rows {
        let health = wait_for_health(&harness.catalog, row.id).await;
        assert!(health.checked_at.is_some(), "the sample check is recorded");
        assert_eq!(health.clean_full_audits, 0);
        assert_eq!(health.full_checked_at, None);
        assert_eq!(
            health.due(i64::MAX / 2),
            Some(nzbvfs_engine::audit::Kind::Full)
        );
        assert_eq!(health.next_full_at, 0, "full-audit deadline untouched");
        assert_eq!(health.segments_total, 0);
        assert_eq!(health.recovery_present, 0);
    }
}

// --------------------------------------------------------------------- T13

/// Sonarr 4.0.20's `SabnzbdProxy` shapes, from the client contract. No SAB
/// request capture is recorded under `tools/arr-sync/tests/fixtures/`, so these
/// are the documented, byte-level shapes Sonarr emits, not invented fields.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn t13_sonarr_v4_request_and_response_shapes() {
    let fixture = fixture_release(false).await;
    let nzb = fixture.nzb.clone();
    let gate = Arc::new(tokio::sync::Semaphore::new(1));
    let _release_on_drop = GateReleaser(gate.clone());
    let harness = start_service(
        fixture,
        gate.clone(),
        None,
        tempfile::tempdir().unwrap().path().to_path_buf(),
    )
    .await;

    // 0.1: every call is `/api`, Accept: application/json, suffix params last.
    let version = http(
        harness.addr,
        "GET",
        &format!("/api?mode=version&apikey={API_KEY}&output=json"),
        &[("Accept", "application/json".into())],
        &[],
    )
    .await;
    assert_eq!(version.status, 200);
    assert!(version.json()["version"].as_str().is_some());

    // get_config: Sonarr reads config.misc.complete_dir and config.categories.
    let config = api(harness.addr, "mode=get_config").await.json();
    assert_eq!(config["config"]["misc"]["complete_dir"], COMPLETE_DIR);
    let categories = config["config"]["categories"].as_array().unwrap();
    assert_eq!(categories[0]["name"], "*");
    assert_eq!(categories[1]["name"], "tv");
    assert_eq!(categories[1]["dir"], "tv");
    assert_eq!(categories[2]["dir"], "movies");
    assert!(config["config"]["misc"]["history_retention"].is_string());
    assert!(config["config"]["servers"].is_array());

    // addfile: Sonarr's exact query and multipart part.
    let boundary = "---------------------------fixtureboundary";
    let body = multipart_body(boundary, "Show.S01E03.1080p-GROUP.nzb", &nzb);
    let add = http(
        harness.addr,
        "POST",
        &format!("/api?mode=addfile&cat=tv&priority=-100&apikey={API_KEY}&output=json"),
        &[
            ("Accept", "application/json".into()),
            (
                "Content-Type",
                format!("multipart/form-data; boundary={boundary}"),
            ),
        ],
        &body,
    )
    .await;
    assert_eq!(add.status, 200);
    let add = add.json();
    let ids = add["nzo_ids"].as_array().expect("nzo_ids must be a list");
    assert!(!ids.is_empty(), "Sonarr rejects an empty nzo_ids");
    assert!(ids.iter().all(|id| id.as_str().is_some()));
    let nzo_id = ids[0].as_str().unwrap().to_string();

    // queue: the fields SabnzbdQueueItem reads, with the exact types.
    let queue = api(harness.addr, "mode=queue&start=0&limit=0&category=tv")
        .await
        .json();
    let queue = &queue["queue"];
    assert!(queue["paused"].is_boolean());
    let slot = queue["slots"]
        .as_array()
        .unwrap()
        .iter()
        .find(|slot| slot["nzo_id"] == nzo_id.as_str())
        .expect("queue slot");
    for key in [
        "status",
        "index",
        "timeleft",
        "mb",
        "mbleft",
        "filename",
        "priority",
        "cat",
        "percentage",
        "nzo_id",
    ] {
        assert!(!slot[key].is_null(), "queue field {key} is present");
    }
    // `timeleft` must be 3 or 4 colon-separated integers for the converter.
    let parts = slot["timeleft"].as_str().unwrap().split(':').count();
    assert!(parts == 3 || parts == 4, "SabnzbdQueueTimeConverter shape");
    assert!(slot["mb"].is_string(), "SAB sends mb as a decimal string");
    assert!(slot["priority"].is_string(), "priority is a named string");

    let history = wait_for_history(harness.addr, &nzo_id, "Completed").await;
    // The fields SabnzbdHistoryItem reads.
    for key in [
        "fail_message",
        "bytes",
        "category",
        "nzb_name",
        "download_time",
        "storage",
        "status",
        "nzo_id",
        "name",
    ] {
        assert!(!history[key].is_null(), "history field {key} is present");
    }
    assert!(history["bytes"].is_u64(), "history bytes are bytes, not MB");
    assert_eq!(history["category"], "tv", "history uses `category`");
    assert!(
        history["storage"]
            .as_str()
            .unwrap()
            .starts_with(COMPLETE_DIR)
    );

    // fullstatus: `completedir`, no underscore.
    let status = api(harness.addr, "mode=fullstatus&skip_dashboard=1")
        .await
        .json();
    assert_eq!(status["status"]["completedir"], COMPLETE_DIR);

    // pause/resume are accepted and echoed.
    let paused = api(harness.addr, "mode=pause").await.json();
    assert_eq!(paused["status"], true);
    let queue = api(harness.addr, "mode=queue&start=0&limit=0").await.json();
    assert_eq!(queue["queue"]["paused"], true);
    let resumed = api(harness.addr, "mode=resume").await.json();
    assert_eq!(resumed["status"], true);

    // `addurl` rejects a non-HTTP scheme without making a request.
    let bad_url = api(
        harness.addr,
        "mode=addurl&name=ftp%3A%2F%2Fexample.invalid%2Fx.nzb",
    )
    .await
    .json();
    assert_eq!(bad_url["status"], false);
}

// ------------------------------------------------------- delete and filters

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn queue_delete_removes_the_pending_row() {
    let fixture = fixture_release(false).await;
    let nzb = fixture.nzb.clone();
    let gate = open_gate();
    let _release_on_drop = GateReleaser(gate.clone());
    let harness = start_service(
        fixture,
        gate.clone(),
        None,
        tempfile::tempdir().unwrap().path().to_path_buf(),
    )
    .await;

    let nzo_id = addfile(harness.addr, "Show.S01E04.nzb", &nzb, "tv").await;
    let queue = api(harness.addr, "mode=queue&start=0&limit=0").await.json();
    assert!(ids_of(&queue["queue"]).contains(&nzo_id));

    let deleted = api(
        harness.addr,
        &format!("mode=queue&name=delete&value={nzo_id}"),
    )
    .await
    .json();
    assert_eq!(deleted["status"], true);
    assert_eq!(deleted["nzo_ids"][0], nzo_id.as_str());
    let queue = api(harness.addr, "mode=queue&start=0&limit=0").await.json();
    assert!(ids_of(&queue["queue"]).is_empty());
    assert!(harness.catalog.members_for_nzo(&nzo_id).unwrap().is_empty());

    // The background open now finds no row; it reports nothing.
    gate.add_permits(1);
    tokio::time::sleep(Duration::from_millis(300)).await;
    let history = api(harness.addr, "mode=history&start=0&limit=60")
        .await
        .json();
    assert!(ids_of(&history["history"]).is_empty());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn history_delete_archive_keeps_completed_rows_and_removes_failed() {
    let fixture = fixture_release(true).await;
    let failed_nzb = fixture.nzb.clone();
    let gate = Arc::new(tokio::sync::Semaphore::new(1));
    let _release_on_drop = GateReleaser(gate.clone());
    let harness = start_service(
        fixture,
        gate.clone(),
        None,
        tempfile::tempdir().unwrap().path().to_path_buf(),
    )
    .await;

    let failed_id = addfile(harness.addr, "Show.S01E05.nzb", &failed_nzb, "tv").await;
    wait_for_history(harness.addr, &failed_id, "Failed").await;

    // A completed job in the same catalogue, built directly so the two
    // histories coexist without a second NNTP fixture.
    let completed_nzo = "SABnzbd_nzo_fixture_completed";
    let completed_path = format!("{COMPLETE_DIR}/tv/Completed.Release/{MEDIA}");
    let nzb = nzbvfs_nzb::Nzb::parse_bytes(&failed_nzb).unwrap();
    let row = nzbvfs_catalog::NewMember::new(
        completed_path.clone(),
        failed_nzb.clone(),
        0,
        nzb.total_bytes(),
        1,
    )
    .with_sab_nzo_id(completed_nzo)
    .with_category("tv");
    let row_id = harness.catalog.insert(&row).unwrap();
    harness
        .catalog
        .mark_ready(row_id, &completed_layout(nzb.total_bytes()), 1)
        .unwrap();

    let history = api(harness.addr, "mode=history&start=0&limit=60")
        .await
        .json();
    assert!(ids_of(&history["history"]).contains(&failed_id));
    assert!(ids_of(&history["history"]).contains(&"SABnzbd_nzo_fixture_completed".to_string()));

    // archive=1 on a completed job hides it and keeps its rows.
    let hidden = api(
        harness.addr,
        &format!("mode=history&name=delete&value={completed_nzo}&archive=1&del_files=0"),
    )
    .await
    .json();
    assert_eq!(hidden["status"], true);
    let history = api(harness.addr, "mode=history&start=0&limit=60")
        .await
        .json();
    assert!(!ids_of(&history["history"]).contains(&"SABnzbd_nzo_fixture_completed".to_string()));
    assert_eq!(
        harness
            .catalog
            .members_for_nzo("SABnzbd_nzo_fixture_completed")
            .unwrap()
            .len(),
        1,
        "the completed row is kept for Plex to read"
    );

    // archive=0 on a failed job deletes its rows.
    api(
        harness.addr,
        &format!("mode=history&name=delete&value={failed_id}&archive=0&del_files=1"),
    )
    .await;
    assert!(
        harness
            .catalog
            .members_for_nzo(&failed_id)
            .unwrap()
            .is_empty()
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn history_filters_by_failed_only_nzo_ids_and_last_update() {
    let fixture = fixture_release(true).await;
    let failed_nzb = fixture.nzb.clone();
    let gate = Arc::new(tokio::sync::Semaphore::new(1));
    let _release_on_drop = GateReleaser(gate.clone());
    let harness = start_service(
        fixture,
        gate.clone(),
        None,
        tempfile::tempdir().unwrap().path().to_path_buf(),
    )
    .await;

    let failed_id = addfile(harness.addr, "Show.S01E06.nzb", &failed_nzb, "tv").await;
    wait_for_history(harness.addr, &failed_id, "Failed").await;

    let completed_nzo = "SABnzbd_nzo_fixture_completed_2";
    let nzb = nzbvfs_nzb::Nzb::parse_bytes(&failed_nzb).unwrap();
    let row = nzbvfs_catalog::NewMember::new(
        format!("{COMPLETE_DIR}/tv/Other.Release/{MEDIA}"),
        failed_nzb.clone(),
        0,
        nzb.total_bytes(),
        1,
    )
    .with_sab_nzo_id(completed_nzo)
    .with_category("tv");
    let row_id = harness.catalog.insert(&row).unwrap();
    harness
        .catalog
        .mark_ready(row_id, &completed_layout(nzb.total_bytes()), 1)
        .unwrap();

    let failed_only = api(harness.addr, "mode=history&failed_only=1&start=0&limit=60")
        .await
        .json();
    let ids = ids_of(&failed_only["history"]);
    assert_eq!(ids, vec![failed_id.clone()]);
    assert_eq!(failed_only["history"]["slots"][0]["status"], "Failed");

    let by_id = api(
        harness.addr,
        &format!("mode=history&nzo_ids={completed_nzo}&start=0&limit=60"),
    )
    .await
    .json();
    assert_eq!(
        ids_of(&by_id["history"]),
        vec!["SABnzbd_nzo_fixture_completed_2".to_string()]
    );

    let current = by_id["history"]["last_history_update"].as_i64().unwrap();
    let unchanged = api(
        harness.addr,
        &format!("mode=history&last_history_update={current}"),
    )
    .await
    .json();
    assert_eq!(unchanged["history"], false, "SAB's no-change short-circuit");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn categories_map_to_complete_dir_subdirectories() {
    let fixture = fixture_release(false).await;
    let nzb = fixture.nzb.clone();
    let gate = Arc::new(tokio::sync::Semaphore::new(1));
    let _release_on_drop = GateReleaser(gate.clone());
    let harness = start_service(
        fixture,
        gate.clone(),
        None,
        tempfile::tempdir().unwrap().path().to_path_buf(),
    )
    .await;

    let nzo_id = addfile(harness.addr, "Movie.2026.1080p-GROUP.nzb", &nzb, "movies").await;
    let slot = wait_for_history(harness.addr, &nzo_id, "Completed").await;
    assert_eq!(slot["category"], "movies");
    assert_eq!(
        slot["storage"],
        format!("{COMPLETE_DIR}/movies/Movie.2026.1080p-GROUP")
    );
    let path = harness.catalog.members_for_nzo(&nzo_id).unwrap()[0]
        .path
        .clone();
    assert_eq!(
        path,
        format!("{COMPLETE_DIR}/movies/Movie.2026.1080p-GROUP/{MEDIA}")
    );
}

/// The mount root is `/` to the filesystem, so a catalogue row must not carry
/// the host mount prefix: a row that does is invisible to `readdir` and
/// `stat`, and Sonarr reports "No files found are eligible for import".
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn complete_dir_below_the_mount_is_stored_mount_relative() {
    let fixture = fixture_release(false).await;
    let nzb = fixture.nzb.clone();
    let gate = Arc::new(tokio::sync::Semaphore::new(1));
    let _release_on_drop = GateReleaser(gate.clone());
    let harness = start_service_with_complete_dir(
        fixture,
        gate.clone(),
        None,
        PathBuf::from("/mnt/nzbvfs"),
        "/mnt/nzbvfs/complete",
        None,
    )
    .await;

    let nzo_id = addfile(harness.addr, "Show.S01E01.1080p-GROUP.nzb", &nzb, "tv").await;
    let slot = wait_for_history(harness.addr, &nzo_id, "Completed").await;
    assert_eq!(
        slot["storage"],
        "/mnt/nzbvfs/complete/tv/Show.S01E01.1080p-GROUP"
    );
    let path = harness.catalog.members_for_nzo(&nzo_id).unwrap()[0]
        .path
        .clone();
    assert_eq!(
        path,
        format!("/complete/tv/Show.S01E01.1080p-GROUP/{MEDIA}")
    );
}

// ------------------------------------------------------------ health/metrics

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn health_reports_pool_mount_and_cache_and_metrics_count() {
    let fixture = fixture_release(false).await;
    let mount = tempfile::tempdir().unwrap();
    let gate = Arc::new(tokio::sync::Semaphore::new(1));
    let _release_on_drop = GateReleaser(gate.clone());
    let harness = start_service(
        fixture,
        gate.clone(),
        Some(CacheHealth {
            used_bytes: 4096,
            budget_bytes: 65536,
        }),
        mount.path().to_path_buf(),
    )
    .await;

    let health = http(harness.addr, "GET", "/health", &[], &[]).await;
    assert_eq!(health.status, 200);
    let body = health.json();
    assert_eq!(body["status"], "ok");
    assert_eq!(body["pool"]["state"], "configured");
    assert_eq!(body["pool"]["servers"], 1);
    assert_eq!(body["mount"]["mounted"], true);
    assert_eq!(body["mount"]["path"], mount.path().to_str().unwrap());
    assert_eq!(body["cache"]["used_bytes"], 4096);
    assert_eq!(body["cache"]["budget_bytes"], 65536);

    let metrics = http(harness.addr, "GET", "/metrics", &[], &[]).await;
    assert_eq!(metrics.status, 200);
    assert!(metrics.content_type.starts_with("text/plain"));
    let text = metrics.text();
    for name in [
        "nzbvfs_sab_requests_total",
        "nzbvfs_sab_opens_total",
        "nzbvfs_sab_failures_total",
        "nzbvfs_sab_bytes_served_total",
    ] {
        assert!(
            text.contains(&format!("# TYPE {name} counter")),
            "{name} type"
        );
    }
    // The article-fetch, cache and readahead families share the listener.
    for (name, kind) in [
        ("nzbvfs_articles_requested_total", "counter"),
        ("nzbvfs_articles_fetched_total", "counter"),
        ("nzbvfs_articles_failed_total", "counter"),
        ("nzbvfs_fetch_bytes_total", "counter"),
        ("nzbvfs_fetch_latency_seconds", "histogram"),
        ("nzbvfs_cache_hits_total", "counter"),
        ("nzbvfs_cache_misses_total", "counter"),
        ("nzbvfs_cache_evictions_total", "counter"),
        ("nzbvfs_fetches_in_flight", "gauge"),
        ("nzbvfs_readahead_plans_total", "counter"),
        ("nzbvfs_readahead_segments_consumed_total", "counter"),
        ("nzbvfs_provider_fetches_total", "counter"),
        ("nzbvfs_prefetch_capacity", "gauge"),
        ("nzbvfs_engine_open_releases", "gauge"),
        ("nzbvfs_engine_volumes", "gauge"),
        ("nzbvfs_engine_hot_article_bytes", "gauge"),
        ("nzbvfs_prefetch_queued", "gauge"),
        ("nzbvfs_prefetch_in_flight", "gauge"),
        ("nzbvfs_prefetch_streams_waiting", "gauge"),
        ("nzbvfs_prefetch_dropped_total", "counter"),
        ("nzbvfs_stream_start_seconds", "histogram"),
        ("nzbvfs_stream_stalls_total", "counter"),
        ("nzbvfs_stream_stall_seconds_total", "counter"),
        ("nzbvfs_stream_play_seconds_total", "counter"),
        ("nzbvfs_stream_stalls_suppressed_total", "counter"),
        ("nzbvfs_stream_avg_rate_bytes_per_second", "gauge"),
        ("nzbvfs_streams_active", "gauge"),
        ("nzbvfs_intake_jobs_total", "counter"),
        ("nzbvfs_intake_jobs_active", "gauge"),
        ("nzbvfs_intake_queue_length", "gauge"),
        ("nzbvfs_fuse_read_bytes_total", "counter"),
        ("nzbvfs_build_info", "gauge"),
    ] {
        assert!(text.contains(&format!("# HELP {name} ")), "{name} help");
        assert!(
            text.contains(&format!("# TYPE {name} {kind}")),
            "{name} type"
        );
    }
    let requests = text
        .lines()
        .find(|line| line.starts_with("nzbvfs_sab_requests_total "))
        .and_then(|line| line.split(' ').nth(1))
        .and_then(|value| value.parse::<u64>().ok())
        .unwrap();
    assert!(requests >= 2, "health and metrics are counted");

    // A missing mount degrades rather than failing the probe.
    let gone = Path::new("/nonexistent-nzbvfs-mount");
    let fixture = fixture_release(false).await;
    let gate = Arc::new(tokio::sync::Semaphore::new(1));
    let _release_on_drop = GateReleaser(gate.clone());
    let harness = start_service(fixture, gate.clone(), None, gone.to_path_buf()).await;
    let health = http(harness.addr, "GET", "/health", &[], &[]).await;
    assert_eq!(health.status, 503);
    assert_eq!(health.json()["mount"]["mounted"], false);
}

/// Holds a mount probe's gate closed until it is opened; opened on drop so a
/// panicked assertion cannot leave a blocking thread parked at shutdown.
type ProbeGate = Arc<(std::sync::Mutex<bool>, std::sync::Condvar)>;

fn open_probe_gate(gate: &ProbeGate) {
    let (open, signal) = &**gate;
    *open.lock().unwrap() = true;
    signal.notify_all();
}

struct ProbeReleaser(ProbeGate);

impl Drop for ProbeReleaser {
    fn drop(&mut self) {
        open_probe_gate(&self.0);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_hung_mount_probe_degrades_health_without_stacking_probes() {
    // The probe blocks until released, the way a stat on a hung FUSE session does.
    let gate: ProbeGate = Arc::new((std::sync::Mutex::new(false), std::sync::Condvar::new()));
    let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let probe: MountProbeFn = {
        let gate = gate.clone();
        let calls = calls.clone();
        Arc::new(move |_: &Path| {
            calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            let (open, signal) = &*gate;
            let mut open = open.lock().unwrap();
            while !*open {
                open = signal.wait(open).unwrap();
            }
            true
        })
    };
    let _probe_release = ProbeReleaser(gate.clone());

    let fixture = fixture_release(false).await;
    let mount = tempfile::tempdir().unwrap();
    let gate_sem = Arc::new(tokio::sync::Semaphore::new(1));
    let _release_on_drop = GateReleaser(gate_sem.clone());
    let harness = start_service_with_complete_dir(
        fixture,
        gate_sem.clone(),
        None,
        mount.path().to_path_buf(),
        COMPLETE_DIR,
        Some(probe),
    )
    .await;

    // The stat hangs; /health must still answer, unhealthy, within its timeout.
    let started = std::time::Instant::now();
    let first = http(harness.addr, "GET", "/health", &[], &[]).await;
    assert!(
        started.elapsed() < Duration::from_secs(10),
        "/health answered within its probe timeout"
    );
    assert_eq!(first.status, 503);
    assert_eq!(first.json()["mount"]["mounted"], false);

    // A second call while that probe is still stuck reports the same
    // outstanding probe and does not start another.
    let second = http(harness.addr, "GET", "/health", &[], &[]).await;
    assert_eq!(second.status, 503);
    assert_eq!(second.json()["mount"]["mounted"], false);
    assert_eq!(
        calls.load(std::sync::atomic::Ordering::SeqCst),
        1,
        "one outstanding mount probe"
    );

    // Once the stat returns, the mount reads as live again.
    open_probe_gate(&gate);
    let recovered = http(harness.addr, "GET", "/health", &[], &[]).await;
    assert_eq!(recovered.status, 200);
    assert_eq!(recovered.json()["mount"]["mounted"], true);
}

// ------------------------------------------------------------ Handler adapters

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn handler_is_callable_without_a_socket() {
    // The HTTP path is the proof; this keeps the exported `Handler` surface
    // compiling for embedders and pins the mode list.
    let fixture = fixture_release(false).await;
    let gate = Arc::new(tokio::sync::Semaphore::new(1));
    let tmp = tempfile::tempdir().unwrap();
    let catalog = Catalog::open(tmp.path().join("c.sqlite")).unwrap();
    let source = Arc::new(AtlasArticleSource::with_config(
        &[server_config(fixture.server.port())],
        SourceConfig::default(),
    ));
    let engine = Arc::new(Engine::with_default_capacity(Arc::new(GateSource {
        inner: source,
        gate,
        missing: None,
        transient: Default::default(),
    })));
    let service = SabService::new(
        SabConfig {
            api_key: API_KEY.into(),
            complete_dir: COMPLETE_DIR.into(),
            mount_path: tmp.path().to_path_buf(),
            categories: vec![Category::new("*", "")],
            pool: PoolHealth {
                servers: 1,
                state: "configured".into(),
            },
        },
        catalog,
        engine,
    );
    let response: Response = Handler::handle(
        &service,
        Request {
            method: "GET".into(),
            path: "/api".into(),
            query: vec![
                ("mode".into(), "pause".into()),
                ("apikey".into(), API_KEY.into()),
                ("output".into(), "json".into()),
            ],
            headers: Default::default(),
            body: Vec::new(),
        },
    )
    .await;
    assert_eq!(response.status, 200);
    let body: Value = serde_json::from_slice(&response.body).unwrap();
    assert_eq!(body, json!({"status": true}));
    let _: BTreeSet<String> = BTreeSet::new();
}

/// Insert a job straight into the catalogue with its own time, so the order
/// tests control completion (or queue-add) time without a second NNTP fixture.
fn insert_job(harness: &Harness, nzo: &str, category: &str, mtime: i64, nzb: &[u8], ready: bool) {
    let size = nzbvfs_nzb::Nzb::parse_bytes(nzb).unwrap().total_bytes();
    let row = nzbvfs_catalog::NewMember::new(
        format!("{COMPLETE_DIR}/{category}/{nzo}/{MEDIA}"),
        nzb.to_vec(),
        0,
        size,
        mtime,
    )
    .with_sab_nzo_id(nzo)
    .with_category(category);
    let row_id = harness.catalog.insert(&row).unwrap();
    if ready {
        harness
            .catalog
            .mark_ready(row_id, &completed_layout(size), mtime)
            .unwrap();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn history_lists_newest_completion_first_and_pages_after_that() {
    let fixture = fixture_release(false).await;
    let nzb = fixture.nzb.clone();
    let gate = Arc::new(tokio::sync::Semaphore::new(1));
    let _release_on_drop = GateReleaser(gate.clone());
    let harness = start_service(
        fixture,
        gate.clone(),
        None,
        tempfile::tempdir().unwrap().path().to_path_buf(),
    )
    .await;

    // The oldest completion has the alphabetically first id and the newest the
    // middle one, so only a real completion-time sort puts the newest on page 1.
    insert_job(&harness, "SABnzbd_nzo_a", "tv", 1_000, &nzb, true);
    insert_job(&harness, "SABnzbd_nzo_b", "tv", 3_000, &nzb, true);
    insert_job(&harness, "SABnzbd_nzo_c", "tv", 2_000, &nzb, true);

    let page1 = api(harness.addr, "mode=history&start=0&limit=2")
        .await
        .json();
    assert_eq!(
        page1["history"]["noofslots"], 3,
        "noofslots is the total, not the page size"
    );
    assert_eq!(
        ids_of(&page1["history"]),
        vec!["SABnzbd_nzo_b".to_string(), "SABnzbd_nzo_c".to_string()]
    );

    // start/limit page through the same newest-first order.
    let page2 = api(harness.addr, "mode=history&start=2&limit=2")
        .await
        .json();
    assert_eq!(ids_of(&page2["history"]), vec!["SABnzbd_nzo_a".to_string()]);
    let middle = api(harness.addr, "mode=history&start=1&limit=1")
        .await
        .json();
    assert_eq!(
        ids_of(&middle["history"]),
        vec!["SABnzbd_nzo_c".to_string()]
    );
    let all = api(harness.addr, "mode=history&start=0&limit=0")
        .await
        .json();
    assert_eq!(
        ids_of(&all["history"]),
        vec![
            "SABnzbd_nzo_b".to_string(),
            "SABnzbd_nzo_c".to_string(),
            "SABnzbd_nzo_a".to_string()
        ]
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn history_category_filter_applies_before_order_and_paging() {
    let fixture = fixture_release(false).await;
    let nzb = fixture.nzb.clone();
    let gate = Arc::new(tokio::sync::Semaphore::new(1));
    let _release_on_drop = GateReleaser(gate.clone());
    let harness = start_service(
        fixture,
        gate.clone(),
        None,
        tempfile::tempdir().unwrap().path().to_path_buf(),
    )
    .await;

    insert_job(&harness, "SABnzbd_nzo_a", "tv", 1_000, &nzb, true);
    insert_job(&harness, "SABnzbd_nzo_b", "tv", 3_000, &nzb, true);
    insert_job(&harness, "SABnzbd_nzo_c", "tv", 2_000, &nzb, true);
    // The newest of all is a movie, so it leads only the unfiltered list.
    insert_job(&harness, "SABnzbd_nzo_movie", "movies", 5_000, &nzb, true);

    let unfiltered = api(harness.addr, "mode=history&start=0&limit=1")
        .await
        .json();
    assert_eq!(unfiltered["history"]["noofslots"], 4);
    assert_eq!(
        ids_of(&unfiltered["history"]),
        vec!["SABnzbd_nzo_movie".to_string()]
    );

    let tv_first = api(harness.addr, "mode=history&cat=tv&start=0&limit=1")
        .await
        .json();
    assert_eq!(
        tv_first["history"]["noofslots"], 3,
        "the count is the filtered total"
    );
    assert_eq!(
        ids_of(&tv_first["history"]),
        vec!["SABnzbd_nzo_b".to_string()]
    );

    let tv_second = api(harness.addr, "mode=history&cat=tv&start=1&limit=1")
        .await
        .json();
    assert_eq!(
        ids_of(&tv_second["history"]),
        vec!["SABnzbd_nzo_c".to_string()]
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn queue_lists_oldest_pending_job_first() {
    let fixture = fixture_release(false).await;
    let nzb = fixture.nzb.clone();
    // Keep the gate shut so the pending rows stay queued for the whole test.
    let gate = Arc::new(tokio::sync::Semaphore::new(0));
    let _release_on_drop = GateReleaser(gate.clone());
    let harness = start_service(
        fixture,
        gate.clone(),
        None,
        tempfile::tempdir().unwrap().path().to_path_buf(),
    )
    .await;

    // SABnzbd's queue is FIFO: the job added first is index 0, whatever its id.
    insert_job(&harness, "SABnzbd_nzo_z", "tv", 1_000, &nzb, false);
    insert_job(&harness, "SABnzbd_nzo_m", "tv", 2_000, &nzb, false);

    let queue = api(harness.addr, "mode=queue&start=0&limit=0").await.json();
    assert_eq!(
        ids_of(&queue["queue"]),
        vec!["SABnzbd_nzo_z".to_string(), "SABnzbd_nzo_m".to_string()]
    );
    assert_eq!(queue["queue"]["slots"][0]["index"], 0);
    assert_eq!(queue["queue"]["slots"][1]["index"], 1);
    assert_eq!(queue["queue"]["noofslots"], 2);
}

/// WI-4519: the provider answers busy (a transient `Timeout`) while the job
/// opens. The job must not be failed back to Sonarr: it stays pending, and
/// completes once the provider answers.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_busy_provider_at_open_does_not_fail_the_job() {
    let fixture = fixture_release(false).await;
    let nzb = fixture.nzb.clone();
    let transient = Arc::new(std::sync::atomic::AtomicUsize::new(3));
    let harness = start_service_stat(
        fixture,
        Arc::new(tokio::sync::Semaphore::new(1 << 20)),
        None,
        tempfile::tempdir().unwrap().path().to_path_buf(),
        COMPLETE_DIR,
        None,
        Some(Default::default()),
        transient.clone(),
    )
    .await;
    let nzo_id = addfile(harness.addr, "Show.S01E09.1080p-GROUP.nzb", &nzb, "tv").await;
    let slot = wait_for_history(harness.addr, &nzo_id, "Completed").await;
    assert_eq!(slot["status"], "Completed");
    assert_eq!(
        transient.load(std::sync::atomic::Ordering::SeqCst),
        0,
        "the busy answers were all met and retried"
    );
    let rows = harness.catalog.members_for_nzo(&nzo_id).unwrap();
    assert!(rows.iter().all(|row| row.state != State::Failed));
}

/// GitHub #54: a job pending when the process stopped has a stored NZB and no
/// task. After a restart (`resume_pending`) it must reach a verdict.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn pending_jobs_are_resumed_after_a_restart() {
    let fixture = fixture_release(false).await;
    let nzb = fixture.nzb.clone();
    let harness = start_service_stat(
        fixture,
        Arc::new(tokio::sync::Semaphore::new(1 << 20)),
        None,
        tempfile::tempdir().unwrap().path().to_path_buf(),
        COMPLETE_DIR,
        None,
        Some(Default::default()),
        Default::default(),
    )
    .await;
    // The rows the previous process left: stored, pending, no task.
    for n in 0..3 {
        insert_job(
            &harness,
            &format!("SABnzbd_nzo_stranded{n}"),
            "tv",
            100 + n,
            &nzb,
            false,
        );
    }
    // A finished job must be left alone.
    insert_job(&harness, "SABnzbd_nzo_done", "tv", 50, &nzb, true);
    assert_eq!(harness.service.resume_pending(2), 3);
    for n in 0..3 {
        let nzo = format!("SABnzbd_nzo_stranded{n}");
        let slot = wait_for_history(harness.addr, &nzo, "Completed").await;
        assert_eq!(slot["status"], "Completed");
        let rows = harness.catalog.members_for_nzo(&nzo).unwrap();
        assert!(rows.iter().all(|row| row.state == State::Ready));
    }
    // Nothing is left pending, so a second restart finds no work, and the
    // gauges are back at rest.
    assert_eq!(harness.service.resume_pending(2), 0);
    let text = http(harness.addr, "GET", "/metrics", &[], &[]).await.text();
    assert!(text.contains("nzbvfs_intake_jobs_active 0"), "{text}");
    assert!(text.contains("nzbvfs_intake_queue_length 0"), "{text}");
}

/// A gauge's value from the `/metrics` text.
async fn gauge(harness: &Harness, name: &str) -> u64 {
    let text = http(harness.addr, "GET", "/metrics", &[], &[]).await.text();
    text.lines()
        .find_map(|line| line.strip_prefix(&format!("{name} ")))
        .unwrap_or_else(|| panic!("no {name} in {text}"))
        .trim()
        .parse()
        .unwrap()
}

/// A harness whose article fetches never answer (the gate is closed), so
/// every job it drives stays running, blocked in its open, until the returned
/// releaser drops at the end of the test.
async fn stalled_harness() -> (Harness, Vec<u8>, GateReleaser) {
    let gate = Arc::new(tokio::sync::Semaphore::new(0));
    let fixture = fixture_release(false).await;
    let nzb = fixture.nzb.clone();
    let harness = start_service_stat(
        fixture,
        gate.clone(),
        None,
        tempfile::tempdir().unwrap().path().to_path_buf(),
        COMPLETE_DIR,
        None,
        Some(Default::default()),
        Default::default(),
    )
    .await;
    (harness, nzb, GateReleaser(gate))
}

/// `resume_pending` never runs more than `concurrency` jobs at once; the rest
/// wait in the queue gauge.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn resume_pending_respects_its_concurrency_limit() {
    let (harness, nzb, _release) = stalled_harness().await;
    for n in 0..5 {
        insert_job(
            &harness,
            &format!("SABnzbd_nzo_cap{n}"),
            "tv",
            100 + n,
            &nzb,
            false,
        );
    }
    assert_eq!(harness.service.resume_pending(2), 5);
    let mut peak = 0;
    for _ in 0..30 {
        peak = peak.max(gauge(&harness, "nzbvfs_intake_jobs_active").await);
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert_eq!(peak, 2, "two run, never more");
    assert_eq!(gauge(&harness, "nzbvfs_intake_queue_length").await, 3);
}

/// A second `resume_pending` (or a resume racing an enqueue) must not drive a
/// job whose task is still running.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_second_resume_does_not_redrive_running_jobs() {
    let (harness, nzb, _release) = stalled_harness().await;
    for n in 0..3 {
        insert_job(
            &harness,
            &format!("SABnzbd_nzo_twice{n}"),
            "tv",
            100 + n,
            &nzb,
            false,
        );
    }
    assert_eq!(harness.service.resume_pending(3), 3);
    for _ in 0..100 {
        if gauge(&harness, "nzbvfs_intake_jobs_active").await == 3 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert_eq!(gauge(&harness, "nzbvfs_intake_jobs_active").await, 3);
    assert_eq!(
        harness.service.resume_pending(3),
        0,
        "all three are running"
    );
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert_eq!(gauge(&harness, "nzbvfs_intake_jobs_active").await, 3);
    assert_eq!(gauge(&harness, "nzbvfs_intake_queue_length").await, 0);
}

// ------------------------------------------------------------ WI-4531 repairs

/// Add a release with repair on, let it complete, and mark each member the way
/// an intake that queued a repair leaves it.
async fn degraded_release_awaiting_repair() -> (Harness, String) {
    let fixture = fixture_release_kind(FixtureKind::Rar5, false).await;
    let nzb = fixture.nzb.clone();
    let harness = start_service_repair(
        fixture,
        Arc::new(tokio::sync::Semaphore::new(1 << 20)),
        None,
        tempfile::tempdir().unwrap().path().to_path_buf(),
        COMPLETE_DIR,
        None,
        Some(Default::default()),
        Default::default(),
        true,
    )
    .await;
    let nzo_id = addfile(harness.addr, "Show.S01E06.1080p-GROUP.nzb", &nzb, "tv").await;
    wait_for_history(harness.addr, &nzo_id, "Completed").await;
    // Else the intake's own record could land on top of what a test writes.
    for row in harness.catalog.members_for_nzo(&nzo_id).unwrap() {
        wait_for_health(&harness.catalog, row.id).await;
    }
    (harness, nzo_id)
}

/// The intake health of a member. History shows a job Completed once it is
/// published, which is just before the intake check is recorded, so wait.
async fn wait_for_health(catalog: &Catalog, member_id: i64) -> nzbvfs_engine::audit::Health {
    for _ in 0..600 {
        if let Some(health) = catalog.member_health(member_id).unwrap() {
            return health;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    panic!("the intake check was never recorded");
}

async fn wait_for_job(catalog: &Catalog, nzo_id: &str) -> nzbvfs_catalog::RepairJob {
    for _ in 0..600 {
        if let Some(job) = catalog.repair_job(nzo_id).unwrap()
            && job.state != nzbvfs_catalog::RepairJobState::Queued
        {
            return job;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    panic!("the repair job never finished");
}

/// A restart re-drives a repair that was queued, once, and records an outcome.
#[tokio::test]
async fn a_restart_redrives_a_queued_repair() {
    let (harness, nzo_id) = degraded_release_awaiting_repair().await;
    // What a process that stopped mid-repair leaves behind.
    harness.catalog.queue_repair_job(&nzo_id, 0, 0, 1).unwrap();
    assert_eq!(harness.service.resume_repairs(4), 1, "one queued repair");
    let job = wait_for_job(&harness.catalog, &nzo_id).await;
    assert_ne!(job.state, nzbvfs_catalog::RepairJobState::Queued);
    // Finished: a second restart finds nothing to re-drive.
    assert_eq!(harness.service.resume_repairs(4), 0);
}

/// A member left Degraded with "repair queued" by a build that recorded no job
/// is re-driven too, and a repair already alive is not started twice.
#[tokio::test]
async fn a_restart_redrives_a_legacy_queued_member_once() {
    let (harness, nzo_id) = degraded_release_awaiting_repair().await;
    for row in harness.catalog.members_for_nzo(&nzo_id).unwrap() {
        let mut health = wait_for_health(&harness.catalog, row.id).await;
        health.state = nzbvfs_engine::audit::HealthState::Degraded;
        health.reason = Some("repair queued".into());
        harness.catalog.save(row.id, &health).unwrap();
    }
    assert_eq!(harness.service.resume_repairs(4), 1);
    // Racing second call: the first's task still holds the release.
    assert_eq!(harness.service.resume_repairs(4), 0);
}

/// A background repair that finds the release busy is not a failure: it waits
/// and records the outcome of the repair that decides, with a structured kind.
#[tokio::test]
async fn a_busy_background_repair_is_not_recorded_as_failed_busy() {
    let (harness, nzo_id) = degraded_release_awaiting_repair().await;
    harness
        .service
        .drive_repair_after(&nzo_id, 0, 0, nzbvfs_engine::RepairFailure::Busy)
        .await
        .unwrap();
    let job = wait_for_job(&harness.catalog, &nzo_id).await;
    assert_ne!(job.failure.as_deref(), Some("busy"), "{job:?}");
    assert!(
        !job.detail.as_deref().unwrap_or_default().contains("busy"),
        "{job:?}"
    );
    if job.state == nzbvfs_catalog::RepairJobState::Failed {
        assert!(job.failure.is_some(), "a failure carries its kind: {job:?}");
    }
}

/// WI-4531: a repair that stays busy past its rounds is not a failure; the job
/// stays queued so the next resume re-drives it.
#[tokio::test]
async fn a_repair_busy_past_its_rounds_stays_queued() {
    let (harness, nzo_id) = degraded_release_awaiting_repair().await;
    harness
        .service
        .drive_repair_after_spent(&nzo_id, 0, 0, nzbvfs_engine::RepairFailure::Busy, (3, 0))
        .await
        .unwrap();
    let job = harness.catalog.repair_job(&nzo_id).unwrap().unwrap();
    assert_eq!(job.state, nzbvfs_catalog::RepairJobState::Queued, "{job:?}");
    assert_eq!(job.failure.as_deref(), Some("busy"));
    assert_eq!(harness.catalog.pending_repair_jobs().unwrap().len(), 1);
}

/// WI-4531: the hourly budget is temporary. With retries spent the job stays
/// queued, recorded as a budget deferral, not a final failure.
#[tokio::test]
async fn a_budget_refusal_is_recorded_as_retry_later() {
    let (harness, nzo_id) = degraded_release_awaiting_repair().await;
    harness
        .service
        .drive_repair_after_spent(&nzo_id, 0, 0, nzbvfs_engine::RepairFailure::Budget, (0, 3))
        .await
        .unwrap();
    let job = harness.catalog.repair_job(&nzo_id).unwrap().unwrap();
    assert_eq!(job.state, nzbvfs_catalog::RepairJobState::Queued, "{job:?}");
    assert_eq!(job.failure.as_deref(), Some("budget"));
}

/// WI-4531: after the budget window the repair is re-driven and decides.
#[tokio::test]
async fn a_budget_refused_repair_is_retried_after_the_window() {
    nzbvfs_sab::set_repair_budget_window_ms(50);
    let (harness, nzo_id) = degraded_release_awaiting_repair().await;
    harness
        .service
        .drive_repair_after(&nzo_id, 0, 0, nzbvfs_engine::RepairFailure::Budget)
        .await
        .unwrap();
    let job = wait_for_job(&harness.catalog, &nzo_id).await;
    assert_ne!(job.failure.as_deref(), Some("budget"), "{job:?}");
    assert!(job.attempts >= 1);
}

/// WI-4534: a release a read proved bad is re-checked once, in full, by the
/// intake lane; an uncoverable one is failed back, and `seen` shrinks.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_suspect_release_gets_one_full_pass_and_is_failed_back() {
    let fixture = fixture_release(false).await;
    let nzb = fixture.nzb.clone();
    let missing: std::collections::HashSet<String> =
        ["<fixture@nzbvfs.invalid>".to_string()].into();
    let harness = start_service_stat(
        fixture,
        Arc::new(tokio::sync::Semaphore::new(1 << 20)),
        None,
        tempfile::tempdir().unwrap().path().to_path_buf(),
        COMPLETE_DIR,
        None,
        Some(missing),
        Default::default(),
    )
    .await;
    insert_job(&harness, "suspect1", "tv", 1_000, &nzb, true);
    let size = nzbvfs_nzb::Nzb::parse_bytes(&nzb).unwrap().total_bytes();
    let engine = harness.service.engine();
    let release = engine
        .reopen("suspect1", completed_layout(size), None)
        .unwrap();
    let member = release.member(0).unwrap();
    let mut buf = vec![0u8; 64];
    for _ in 0..6 {
        assert!(member.read_at(0, &mut buf).await.is_err());
    }
    assert_eq!(engine.recheck_tracked(), 1);

    assert_eq!(harness.service.drain_rechecks().await, 1, "one pass");
    assert_eq!(harness.service.drain_rechecks().await, 0, "no second pass");
    assert_eq!(engine.recheck_tracked(), 0, "seen shrank");
    let rows = harness.catalog.members_for_nzo("suspect1").unwrap();
    assert!(
        rows.iter().all(|row| row.state == State::Failed),
        "{rows:?}"
    );
    assert!(
        rows[0]
            .error
            .as_deref()
            .unwrap()
            .contains("articles missing")
    );
}

/// WI-4534: a re-check that panics must not kill the drain; the next release
/// is still re-checked and the panicked id leaves `seen`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_panicking_recheck_does_not_stop_the_drain() {
    let fixture = fixture_release(false).await;
    let nzb = fixture.nzb.clone();
    let missing: std::collections::HashSet<String> =
        ["<fixture@nzbvfs.invalid>".to_string()].into();
    let harness = start_service_stat(
        fixture,
        Arc::new(tokio::sync::Semaphore::new(1 << 20)),
        None,
        tempfile::tempdir().unwrap().path().to_path_buf(),
        COMPLETE_DIR,
        None,
        Some(missing),
        Default::default(),
    )
    .await;
    let size = nzbvfs_nzb::Nzb::parse_bytes(&nzb).unwrap().total_bytes();
    let engine = harness.service.engine();
    for id in ["panic1", "after1"] {
        insert_job(&harness, id, "tv", 1_000, &nzb, true);
        let release = engine.reopen(id, completed_layout(size), None).unwrap();
        let member = release.member(0).unwrap();
        let mut buf = vec![0u8; 64];
        for _ in 0..3 {
            assert!(member.read_at(0, &mut buf).await.is_err());
        }
    }
    assert_eq!(engine.recheck_tracked(), 2);

    nzbvfs_sab::set_recheck_panic_for(Some("panic1"));
    let done = harness.service.drain_rechecks().await;
    nzbvfs_sab::set_recheck_panic_for(None);

    assert_eq!(done, 2, "the drain went past the panic");
    assert_eq!(engine.recheck_tracked(), 0, "panicked id left seen");
    let rows = harness.catalog.members_for_nzo("after1").unwrap();
    assert!(
        rows.iter().all(|row| row.state == State::Failed),
        "next release was re-checked: {rows:?}"
    );
}

// ------------------------------------------------------------ WI-4566 pause

/// A backlog grabbed while intake is paused is not claimed: no job runs (so
/// no blocking thread is held), the UI queue shows each as paused, nothing
/// fails, and a resume drives every one to completion.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_paused_backlog_holds_no_claim_and_resume_processes_it() {
    let fixture = fixture_release(false).await;
    let nzb = fixture.nzb.clone();
    let harness = start_service_stat(
        fixture,
        Arc::new(tokio::sync::Semaphore::new(1 << 20)),
        None,
        tempfile::tempdir().unwrap().path().to_path_buf(),
        COMPLETE_DIR,
        None,
        Some(Default::default()),
        Default::default(),
    )
    .await;
    assert_eq!(api(harness.addr, "mode=pause").await.json()["status"], true);
    let mut ids = Vec::new();
    for n in 0..4 {
        ids.push(
            addfile(
                harness.addr,
                &format!("Paused.Show.S01E0{n}.nzb"),
                &nzb,
                "tv",
            )
            .await,
        );
    }
    // Long enough for an old 500 ms pause loop to have claimed each job.
    tokio::time::sleep(Duration::from_millis(700)).await;
    assert_eq!(gauge(&harness, "nzbvfs_intake_jobs_active").await, 0);
    let queue = http(harness.addr, "GET", "/api/ui/queue", &[], &[])
        .await
        .json();
    let jobs = queue["items"].as_array().unwrap().clone();
    assert_eq!(jobs.len(), 4, "{queue}");
    for job in &jobs {
        assert_eq!(job["state"], "queued", "{job}");
        assert_eq!(job["stage"], "paused", "{job}");
    }
    for id in &ids {
        let rows = harness.catalog.members_for_nzo(id).unwrap();
        assert!(rows.iter().all(|row| row.state == State::Pending));
    }
    assert_eq!(
        api(harness.addr, "mode=resume").await.json()["status"],
        true
    );
    for id in &ids {
        wait_for_history(harness.addr, id, "Completed").await;
        let rows = harness.catalog.members_for_nzo(id).unwrap();
        assert!(
            rows.iter().all(|row| row.state == State::Ready),
            "never failed"
        );
    }
}
