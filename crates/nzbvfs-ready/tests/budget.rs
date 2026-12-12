//! WI-5520 (ED-11): the connection budget end to end, against a fake
//! nzbvault arbiter and the fixture NNTP server.
//!
//! The fake arbiter applies the contract's formula, engine grant =
//! `min(engine_demand, L - H - verifier_active)`, so the tests show demand
//! going out, the grant coming back and the socket count following it.

use std::collections::BTreeMap;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpListener;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use atlas::config::UsenetServer;
use nzbvfs_article::{
    ArticleSource, AtlasArticleSource, FetchClass, GrantSource, MessageId, SizeHint, SocketBudget,
    priority::with_class,
};
use nzbvfs_fixture::fixture::{FixtureKind, FixtureOptions, generate};
use nzbvfs_fixture::nntp::{MockNntpServer, MockServerConfig};
use nzbvfs_fixture::yenc::PostOptions;
use nzbvfs_ready::ApiError;
use nzbvfs_ready::budget::{
    Allowance, AllowanceOutcome, BudgetApi, BudgetClient, DemandReport, HttpBudgetApi,
    ServerAllowance,
};

const CONNECTIONS: u32 = 10;

fn server_config(port: u16) -> UsenetServer {
    let mut server = UsenetServer::new("127.0.0.1", "fixture", "fixture", port);
    server.ssl = Some(false);
    server.compress = Some(false);
    server.connections = Some(CONNECTIONS);
    server.priority = 1;
    server
}

/// A release of `articles` small articles; returns the fixture and the ids.
fn make_fixture(
    root: &std::path::Path,
    articles: usize,
) -> (nzbvfs_fixture::Fixture, Vec<MessageId>) {
    let media = root.join("Episode.S01E01.mkv");
    let data: Vec<u8> = (0..(articles * 4096) as u32)
        .map(|n| (n.wrapping_mul(2654435761) >> 7) as u8)
        .collect();
    std::fs::write(&media, &data).unwrap();
    let fixture = generate(
        &media,
        &root.join("fixture"),
        &FixtureOptions {
            kinds: vec![FixtureKind::Plain],
            post: PostOptions {
                article_size: 4096,
                ..Default::default()
            },
            ..Default::default()
        },
    )
    .unwrap();
    let posted = fixture.releases[0]
        .posted_file("Episode.S01E01.mkv")
        .unwrap();
    let ids = posted
        .articles
        .iter()
        .map(|a| MessageId::parse(&a.message_id).unwrap())
        .collect();
    (fixture, ids)
}

/// nzbvault's arbiter, in memory: one server, limit `L`, headroom `H`, and a
/// verifier holding `verifier_active` sockets. `delay` holds the grant back
/// from when demand first rises, standing in for the scanner parking.
struct FakeArbiter {
    room: usize,
    verifier_active: AtomicUsize,
    demand: Mutex<BTreeMap<String, u64>>,
    reports: Mutex<Vec<DemandReport>>,
    first_demand: Mutex<Option<Instant>>,
    delay: Duration,
    down: AtomicBool,
}

impl FakeArbiter {
    fn new(room: usize, verifier_active: usize, delay: Duration) -> Arc<Self> {
        Arc::new(FakeArbiter {
            room,
            verifier_active: AtomicUsize::new(verifier_active),
            demand: Mutex::new(BTreeMap::new()),
            reports: Mutex::new(Vec::new()),
            first_demand: Mutex::new(None),
            delay,
            down: AtomicBool::new(false),
        })
    }

    fn max_reported(&self, server: &str) -> u64 {
        self.reports
            .lock()
            .unwrap()
            .iter()
            .filter_map(|r| r.connections.get(server).copied())
            .max()
            .unwrap_or(0)
    }
}

impl BudgetApi for FakeArbiter {
    fn put_demand(&self, report: &DemandReport) -> Result<(), ApiError> {
        if self.down.load(Ordering::SeqCst) {
            return Err(ApiError::transient("connection refused"));
        }
        assert_eq!((report.version, report.ttl_seconds), (1, 10));
        if report.connections.values().any(|n| *n > 0) {
            self.first_demand
                .lock()
                .unwrap()
                .get_or_insert_with(Instant::now);
        }
        *self.demand.lock().unwrap() = report.connections.clone();
        self.reports.lock().unwrap().push(report.clone());
        Ok(())
    }

    fn allowance(&self, _etag: Option<&str>) -> Result<AllowanceOutcome, ApiError> {
        if self.down.load(Ordering::SeqCst) {
            return Err(ApiError::transient("connection refused"));
        }
        let held_back = self
            .first_demand
            .lock()
            .unwrap()
            .is_none_or(|at| at.elapsed() < self.delay);
        let free = self
            .room
            .saturating_sub(self.verifier_active.load(Ordering::SeqCst)) as u64;
        let servers = self
            .demand
            .lock()
            .unwrap()
            .iter()
            .map(|(server, demand)| {
                let grant = if held_back { 0 } else { (*demand).min(free) };
                (
                    server.clone(),
                    ServerAllowance {
                        allowance: grant,
                        engine_demand: *demand,
                        ..Default::default()
                    },
                )
            })
            .collect();
        Ok(AllowanceOutcome::Fresh {
            allowance: Allowance {
                version: 1,
                holder: "engine".into(),
                servers,
            },
            etag: None,
        })
    }
}

struct Setup {
    _tmp: tempfile::TempDir,
    _server: MockNntpServer,
    label: String,
    ids: Vec<MessageId>,
    budget: Arc<SocketBudget>,
    source: Arc<AtlasArticleSource>,
}

async fn setup(floor: usize, latency: Duration) -> Setup {
    let tmp = tempfile::tempdir().unwrap();
    let (fixture, ids) = make_fixture(tmp.path(), 24);
    let server = MockNntpServer::start(
        fixture.store.clone(),
        MockServerConfig::default().with_latency(latency),
    )
    .await
    .unwrap();
    let budget = Arc::new(SocketBudget::new(floor));
    let source =
        AtlasArticleSource::new(&[server_config(server.port())]).with_budget(budget.clone());
    let label = source.server_labels().remove(0);
    Setup {
        _tmp: tmp,
        _server: server,
        label,
        ids,
        budget,
        source: Arc::new(source),
    }
}

fn start_client(budget: &Arc<SocketBudget>, api: Arc<dyn BudgetApi>) {
    BudgetClient::new(budget.clone(), api).spawn().unwrap();
}

async fn fetch_all(source: &Arc<AtlasArticleSource>, ids: &[MessageId], class: FetchClass) {
    let tasks: Vec<_> = ids
        .iter()
        .cloned()
        .map(|id| {
            let source = source.clone();
            tokio::spawn(async move {
                with_class(class, async {
                    source.fetch(&id, SizeHint::default()).await
                })
                .await
            })
        })
        .collect();
    for task in tasks {
        task.await.unwrap().unwrap();
    }
}

fn open_sockets(budget: &SocketBudget) -> usize {
    budget.snapshot()[0].open.unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn demand_goes_out_the_grant_comes_back_and_sockets_follow_it() {
    let s = setup(8, Duration::from_millis(50)).await;
    // L - H = 10, the verifier holds 7: the engine may have 3.
    let arbiter = FakeArbiter::new(10, 7, Duration::ZERO);
    start_client(&s.budget, arbiter.clone());

    fetch_all(&s.source, &s.ids, FetchClass::Readahead).await;
    let snap = s.budget.snapshot()[0].clone();
    assert_eq!(s.budget.source(), GrantSource::Arbiter);
    // Demand counted the queued read-ahead, capped at the ceiling.
    assert_eq!(arbiter.max_reported(&s.label), u64::from(CONNECTIONS));
    // Before the first answer the floor (8) applied; once the arbiter
    // answered, at most its grant of 3.
    assert!(snap.peak_in_use <= 8, "{snap:?}");
    assert_eq!(snap.grant, 3, "{snap:?}");
    assert!(open_sockets(&s.budget) <= 3, "{snap:?}");

    // The verifier parks: the grant rises and more sockets are used.
    arbiter.verifier_active.store(0, Ordering::SeqCst);
    let before = s.budget.snapshot()[0].peak_in_use;
    fetch_all(&s.source, &s.ids, FetchClass::Readahead).await;
    let snap = s.budget.snapshot()[0].clone();
    assert!(snap.grant > 3, "{snap:?}");
    assert!(snap.peak_in_use >= before, "{snap:?}");
    assert!(open_sockets(&s.budget) <= snap.grant.max(1), "{snap:?}");

    // The verifier takes them back: a falling grant closes the idle sockets.
    arbiter.verifier_active.store(9, Ordering::SeqCst);
    fetch_all(&s.source, &s.ids[..2], FetchClass::Urgent).await;
    let deadline = Instant::now() + Duration::from_secs(5);
    while s.budget.snapshot()[0].grant > 1 && Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(s.budget.snapshot()[0].grant <= 1);
    assert!(open_sockets(&s.budget) <= 1, "{:?}", s.budget.snapshot());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_urgent_read_waits_for_a_late_grant_then_goes_first() {
    let s = setup(8, Duration::from_millis(20)).await;
    // nzbvault answers, but the grant only arrives 600 ms after demand rises
    // (the scanner parking its workers).
    const LATE: Duration = Duration::from_millis(600);
    let arbiter = FakeArbiter::new(10, 0, LATE);
    start_client(&s.budget, arbiter.clone());
    // Let the client's first round set every grant to 0 (no demand yet).
    let deadline = Instant::now() + Duration::from_secs(5);
    while s.budget.snapshot()[0].grant != 0 && Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert_eq!(s.budget.snapshot()[0].grant, 0);

    // The urgent read finds no socket granted. Background work queued just
    // after it must not get ahead of it when the grant arrives.
    let started = Instant::now();
    let urgent = {
        let source = s.source.clone();
        let id = s.ids[0].clone();
        tokio::spawn(async move { source.fetch(&id, SizeHint::default()).await })
    };
    tokio::time::sleep(Duration::from_millis(20)).await;
    let background = {
        let source = s.source.clone();
        let ids = s.ids[1..].to_vec();
        tokio::spawn(async move { fetch_all(&source, &ids, FetchClass::Background).await })
    };
    urgent.await.unwrap().unwrap();
    let first_byte = started.elapsed();
    eprintln!("urgent first byte with a {LATE:?} late grant: {first_byte:?}");
    assert!(
        first_byte >= LATE - Duration::from_millis(50),
        "{first_byte:?}"
    );
    // The client polls every 200 ms while starved: the read follows the
    // grant within a poll, plus the article's own round trip.
    assert!(
        first_byte < LATE + Duration::from_millis(800),
        "{first_byte:?}"
    );
    // Background used only what was left; it still finishes.
    background.await.unwrap();
    assert!(arbiter.max_reported(&s.label) >= 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn with_nzbvault_unreachable_the_floor_still_serves() {
    let s = setup(3, Duration::from_millis(30)).await;
    let arbiter = FakeArbiter::new(10, 0, Duration::ZERO);
    arbiter.down.store(true, Ordering::SeqCst);
    start_client(&s.budget, arbiter.clone());
    fetch_all(&s.source, &s.ids, FetchClass::Urgent).await;
    let snap = s.budget.snapshot()[0].clone();
    assert_eq!(s.budget.source(), GrantSource::Floor);
    assert_eq!(snap.grant, 3);
    assert!(snap.peak_in_use <= 3, "{snap:?}");
    assert!(open_sockets(&s.budget) <= 3);
}

/// A one-shot HTTP server: answers each request from `answer(method, path,
/// if_none_match, body)` with `(status, body, etag)`.
fn http_server(
    answer: impl Fn(&str, &str, Option<&str>, &str) -> (u16, String, Option<String>) + Send + 'static,
) -> (String, Arc<Mutex<Vec<String>>>) {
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
            let mut parts = line.split_whitespace();
            let method = parts.next().unwrap_or("").to_string();
            let path = parts.next().unwrap_or("").to_string();
            let mut length = 0usize;
            let mut etag = None;
            let mut auth = String::new();
            loop {
                let mut header = String::new();
                reader.read_line(&mut header).unwrap();
                let header = header.trim_end();
                if header.is_empty() {
                    break;
                }
                let (name, value) = header.split_once(':').unwrap();
                match name.to_ascii_lowercase().as_str() {
                    "content-length" => length = value.trim().parse().unwrap(),
                    "if-none-match" => etag = Some(value.trim().to_string()),
                    "authorization" => auth = value.trim().to_string(),
                    _ => {}
                }
            }
            let mut body = vec![0; length];
            reader.read_exact(&mut body).unwrap();
            let body = String::from_utf8(body).unwrap();
            log.lock()
                .unwrap()
                .push(format!("{method} {path} {auth} {body}"));
            let (status, reply, tag) = answer(&method, &path, etag.as_deref(), &body);
            let mut head = format!(
                "HTTP/1.1 {status} X\r\nContent-Length: {}\r\nConnection: close\r\n",
                reply.len()
            );
            if let Some(tag) = tag {
                head.push_str(&format!("ETag: {tag}\r\n"));
            }
            head.push_str("\r\n");
            let _ = stream.write_all(head.as_bytes());
            let _ = stream.write_all(reply.as_bytes());
        }
    });
    (base, seen)
}

#[test]
fn the_http_client_speaks_the_v1_contract() {
    let (base, seen) = http_server(|method, path, etag, _body| {
        match (method, path) {
        ("PUT", "/api/v1/budget/demand") => (204, String::new(), None),
        ("GET", "/api/v1/budget/allowance?holder=engine") if etag == Some("\"e1\"") => {
            (304, String::new(), None)
        }
        ("GET", "/api/v1/budget/allowance?holder=engine") => (
            200,
            r#"{"version":1,"holder":"engine","future":1,"servers":{"s":{"limit":50,"headroom":5,"allowance":12,"engine_demand":12,"verifier_active":30}}}"#.into(),
            Some("\"e1\"".into()),
        ),
        _ => (404, String::new(), None),
    }
    });
    let api = HttpBudgetApi::new(&base, "secret".into(), Duration::from_secs(2));
    api.put_demand(&DemandReport {
        version: 1,
        connections: BTreeMap::from([("s".to_string(), 12)]),
        ttl_seconds: 10,
    })
    .unwrap();
    let AllowanceOutcome::Fresh { allowance, etag } = api.allowance(None).unwrap() else {
        panic!("expected a fresh allowance");
    };
    assert_eq!(allowance.servers["s"].allowance, 12);
    assert_eq!(etag.as_deref(), Some("\"e1\""));
    assert_eq!(
        api.allowance(etag.as_deref()).unwrap(),
        AllowanceOutcome::NotModified
    );
    let seen = seen.lock().unwrap();
    assert_eq!(
        seen[0],
        r#"PUT /api/v1/budget/demand Bearer secret {"version":1,"connections":{"s":12},"ttl_seconds":10}"#
    );
}

#[test]
fn an_unknown_version_or_a_422_falls_back_to_the_floor() {
    for (status, body) in [
        (422u16, String::new()),
        (
            200,
            r#"{"version":2,"servers":{"s":{"allowance":1}}}"#.to_string(),
        ),
    ] {
        let (base, _) = http_server(move |method, _, _, _| match method {
            "PUT" if status == 422 => (422, String::new(), None),
            "PUT" => (204, String::new(), None),
            _ => (status, body.clone(), None),
        });
        let budget = Arc::new(SocketBudget::new(5));
        budget.register("s", 20, None);
        budget.set_grant("s", 1);
        let api = Arc::new(HttpBudgetApi::new(
            &base,
            "t".into(),
            Duration::from_secs(2),
        ));
        let mut client = BudgetClient::new(budget.clone(), api);
        client.step();
        assert_eq!(budget.source(), GrantSource::Floor, "status {status}");
        assert_eq!(budget.snapshot()[0].grant, 5, "status {status}");
    }
}
