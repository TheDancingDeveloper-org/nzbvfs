//! Tests against recorded-shape fixtures (GET only) and a mock `/api/v1`
//! server on a real socket. No test sleeps: time is an injected clock.

use nzbvfs_indexer::*;
use std::collections::{HashMap, VecDeque};
use std::io::{BufRead, BufReader, Write};
use std::net::TcpListener;
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

const KEY: &str = "PROWLARRSECRETKEY";
const T0: u64 = 1_800_000_000; // a fixed "now", mid-day-ish

#[derive(Clone)]
struct Reply {
    status: u16,
    headers: Vec<(String, String)>,
    body: Vec<u8>,
}

fn reply(status: u16, body: impl Into<Vec<u8>>) -> Reply {
    Reply {
        status,
        headers: vec![],
        body: body.into(),
    }
}

#[derive(Clone, Debug)]
struct Seen {
    method: String,
    target: String,
    api_key: Option<String>,
}

struct Mock {
    url: String,
    routes: Arc<Mutex<HashMap<String, VecDeque<Reply>>>>,
    seen: Arc<Mutex<Vec<Seen>>>,
}

impl Mock {
    fn start() -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let routes: Arc<Mutex<HashMap<String, VecDeque<Reply>>>> = Arc::default();
        let seen: Arc<Mutex<Vec<Seen>>> = Arc::default();
        let (r2, s2) = (routes.clone(), seen.clone());
        std::thread::spawn(move || {
            for stream in listener.incoming() {
                let Ok(mut s) = stream else { break };
                let mut r = BufReader::new(s.try_clone().unwrap());
                let mut line = String::new();
                r.read_line(&mut line).unwrap();
                let mut p = line.split_whitespace();
                let (m, target) = (p.next().unwrap().to_string(), p.next().unwrap().to_string());
                let mut api_key = None;
                loop {
                    let mut h = String::new();
                    r.read_line(&mut h).unwrap();
                    if h.trim().is_empty() {
                        break;
                    }
                    if let Some((k, v)) = h.split_once(':')
                        && k.eq_ignore_ascii_case("x-api-key")
                    {
                        api_key = Some(v.trim().to_string());
                    }
                }
                s2.lock().unwrap().push(Seen {
                    method: m.clone(),
                    target: target.clone(),
                    api_key,
                });
                let path = target.split('?').next().unwrap();
                let rep = {
                    let mut g = r2.lock().unwrap();
                    match g.get_mut(&format!("{m} {path}")) {
                        Some(q) if q.len() > 1 => q.pop_front().unwrap(),
                        Some(q) => q.front().cloned().unwrap(),
                        None => reply(404, "{}"),
                    }
                };
                let mut head = format!(
                    "HTTP/1.1 {} X\r\nContent-Length: {}\r\nConnection: close\r\n",
                    rep.status,
                    rep.body.len()
                );
                for (k, v) in &rep.headers {
                    head.push_str(&format!("{k}: {v}\r\n"));
                }
                head.push_str("\r\n");
                let _ = s.write_all(head.as_bytes());
                let _ = s.write_all(&rep.body);
            }
        });
        Self { url, routes, seen }
    }

    fn route(&self, path: &str, replies: Vec<Reply>) {
        self.routes
            .lock()
            .unwrap()
            .insert(format!("GET {path}"), replies.into());
    }

    fn seen(&self) -> Vec<Seen> {
        self.seen.lock().unwrap().clone()
    }

    fn count(&self, prefix: &str) -> usize {
        self.seen()
            .iter()
            .filter(|s| s.target.starts_with(prefix))
            .count()
    }
}

fn fixture(name: &str) -> Vec<u8> {
    std::fs::read(format!(
        "{}/tests/fixtures/{name}",
        env!("CARGO_MANIFEST_DIR")
    ))
    .unwrap()
}

fn search_fixture(mock: &Mock) -> Vec<u8> {
    String::from_utf8(fixture("search-tv.json"))
        .unwrap()
        .replace("PROWLARR_HOST", mock.url.trim_start_matches("http://"))
        .into_bytes()
}

struct Env {
    mock: Mock,
    clock: Arc<AtomicU64>,
    settings: ProwlarrSettings,
}

impl Env {
    fn new(budget: BudgetLimits) -> Self {
        let mock = Mock::start();
        mock.route(
            "/api/v1/system/status",
            vec![reply(200, fixture("system-status.json"))],
        );
        mock.route(
            "/api/v1/indexer",
            vec![reply(200, fixture("indexers.json"))],
        );
        mock.route("/api/v1/search", vec![reply(200, search_fixture(&mock))]);
        let settings = ProwlarrSettings {
            url: mock.url.clone(),
            api_key: Secret::new(KEY),
            budget,
        };
        Self {
            mock,
            clock: Arc::new(AtomicU64::new(T0)),
            settings,
        }
    }

    fn clock(&self) -> Clock {
        let c = self.clock.clone();
        Arc::new(move || c.load(Ordering::SeqCst))
    }

    fn client(&self) -> ProwlarrClient {
        let b = BudgetStore::in_memory(self.settings.budget.clone(), self.clock());
        ProwlarrClient::new(&self.settings, b)
    }

    fn client_at(&self, path: &Path) -> ProwlarrClient {
        let b = BudgetStore::open(path, self.settings.budget.clone(), self.clock()).unwrap();
        ProwlarrClient::new(&self.settings, b)
    }
}

fn limits(hits: u32, grabs: u32) -> BudgetLimits {
    BudgetLimits {
        hits_per_day: hits,
        grabs_per_day: grabs,
        ..BudgetLimits::default()
    }
}

// ---- version, indexers --------------------------------------------------

#[test]
fn version_is_read_and_checked() {
    let e = Env::new(limits(5, 5));
    let c = e.client();
    assert_eq!(c.system_version().unwrap(), "1.31.2.4975");
    let v = c.check_version().unwrap();
    assert_eq!((v.major, v.minor), (1, 31));
    assert!(parse_version("2.0.1").is_ok());
    assert!(matches!(
        parse_version("0.9.0"),
        Err(IndexerError::Version(_))
    ));
    assert!(matches!(
        parse_version("9.0.0"),
        Err(IndexerError::Version(_))
    ));
    assert!(matches!(
        parse_version("nope"),
        Err(IndexerError::Version(_))
    ));
    // The key travels in the header, never in the URL.
    let seen = e.mock.seen();
    assert_eq!(seen[0].api_key.as_deref(), Some(KEY));
    assert!(!seen[0].target.contains(KEY));
}

#[test]
fn indexer_list_carries_capabilities() {
    let e = Env::new(limits(5, 5));
    let list = e.client().indexers().unwrap();
    assert_eq!(list.len(), 4);
    let geek = &list[0];
    assert_eq!((geek.id, geek.name.as_str()), (1, "NZBgeek"));
    assert!(geek.is_usenet() && geek.enabled);
    assert!(geek.capabilities.supports_raw_search);
    assert_eq!(geek.capabilities.limits_max, Some(100));
    assert_eq!(
        geek.capabilities.tv_search_params,
        ["q", "season", "ep", "imdbId", "tvdbId"]
    );
    assert_eq!(
        geek.capabilities.categories[1],
        Category {
            id: 5000,
            name: "TV".into()
        }
    );
    assert!(!list[2].is_usenet());
    assert!(!list[3].enabled);
}

// ---- search parse -------------------------------------------------------

#[test]
fn tv_search_parses_usenet_results_and_drops_torrents() {
    let e = Env::new(limits(5, 5));
    let c = e.client();
    let out = c
        .search_tv(&MediaId::Tvdb(81189), Some(1), Some(2))
        .unwrap();
    assert_eq!(out.dropped_torrent, 1);
    assert_eq!(out.dropped_malformed, 1);
    assert_eq!(out.results.len(), 2);

    let r = &out.results[0];
    assert_eq!((r.indexer_id, r.indexer.as_str()), (1, "NZBgeek"));
    assert_eq!(r.guid, "https://nzbgeek.example/details/aaa111");
    assert_eq!(r.title, "Show.Name.S01E02.1080p.WEB-DL.DDP5.1.H.264-GRP");
    assert_eq!(r.size, 3_221_225_472);
    assert_eq!(r.age_days, Some(12.0));
    assert_eq!(r.published_unix, parse_iso8601("2026-11-13T08:30:15Z"));
    assert_eq!(r.grabs, Some(42));
    assert_eq!(
        r.categories.iter().map(|c| c.id).collect::<Vec<_>>(),
        [5000, 5040]
    );
    assert!(r.download_url.expose().contains("apikey=SECRETINDEXERKEY"));
    let r2 = &out.results[1];
    assert_eq!(r2.grabs, None);
    assert_eq!(r2.published_unix, Some(1_761_083_999)); // 2025-10-21T21:59:59Z
    assert!(out.results.iter().all(|r| r.indexer_id != 3));

    // Only enabled usenet indexers were asked, with the id query and category.
    let s = e
        .mock
        .seen()
        .into_iter()
        .find(|s| s.target.starts_with("/api/v1/search"))
        .unwrap();
    assert!(
        s.target
            .contains("query=%7BTvdbId%3A81189%7D%7BSeason%3A1%7D%7BEpisode%3A2%7D"),
        "{}",
        s.target
    );
    assert!(s.target.contains("type=tvsearch"));
    assert!(s.target.contains("indexerIds=1&indexerIds=2"));
    assert!(!s.target.contains("indexerIds=3") && !s.target.contains("indexerIds=4"));
    assert!(s.target.contains("categories=5000"));
    assert!(!s.target.contains(KEY));
    assert_eq!(s.method, "GET");
}

#[test]
fn movie_and_text_search_and_bad_queries() {
    let e = Env::new(limits(5, 5));
    let c = e.client();
    c.search_movie(&MediaId::Imdb("tt0133093".into())).unwrap();
    c.search_text("Show Name & Co", &[]).unwrap();
    let t: Vec<String> = e
        .mock
        .seen()
        .into_iter()
        .map(|s| s.target)
        .filter(|t| t.contains("/search"))
        .collect();
    assert!(
        t[0].contains("type=movie")
            && t[0].contains("%7BImdbId%3Att0133093%7D")
            && t[0].contains("categories=2000")
    );
    assert!(t[1].contains("type=search") && t[1].contains("query=Show%20Name%20%26%20Co"));
    assert!(!t[1].contains("categories="));

    let before = e.mock.count("/api/v1/search");
    assert!(matches!(
        c.search_movie(&MediaId::Imdb("0133093".into())),
        Err(IndexerError::BadQuery(_))
    ));
    assert!(matches!(
        c.search_text("  ", &[]),
        Err(IndexerError::BadQuery(_))
    ));
    assert!(matches!(
        c.search_tv(&MediaId::Tvdb(1), None, Some(3)),
        Err(IndexerError::BadQuery(_))
    ));
    assert_eq!(
        e.mock.count("/api/v1/search"),
        before,
        "bad queries make no call and spend no budget"
    );
}

#[test]
fn iso8601_dates() {
    assert_eq!(parse_iso8601("1970-01-01T00:00:00Z"), Some(0));
    assert_eq!(parse_iso8601("2000-01-01T00:00:00Z"), Some(946_684_800));
    assert_eq!(
        parse_iso8601("2024-02-29T12:00:00+02:00"),
        Some(1_709_208_000 - 7200)
    );
    assert_eq!(
        parse_iso8601("2024-02-29T12:00:00.987Z"),
        Some(1_709_208_000)
    );
    assert_eq!(parse_iso8601("not a date"), None);
    assert_eq!(parse_iso8601("2024-13-01T00:00:00Z"), None);
}

// ---- budget -------------------------------------------------------------

#[test]
fn hit_budget_is_exhausted_without_a_call() {
    let e = Env::new(limits(2, 5));
    let c = e.client();
    c.search_text("a", &[]).unwrap();
    c.search_text("b", &[]).unwrap();
    let calls = e.mock.count("/api/v1/search");
    let err = c.search_text("c", &[]).unwrap_err();
    assert!(
        matches!(
            err,
            IndexerError::BudgetExhausted {
                kind: BudgetKind::Hits,
                limit: 2,
                ..
            }
        ),
        "{err:?}"
    );
    assert_eq!(
        e.mock.count("/api/v1/search"),
        calls,
        "over budget must not hit Prowlarr"
    );
    // Both usenet indexers (1 and 2) spent two hits.
    assert_eq!(c.budget().usage(1).hits, 2);
    assert_eq!(c.budget().usage(2).hits, 2);
    assert_eq!(c.budget().usage(3).hits, 0, "torrent indexer never queried");
}

#[test]
fn one_spent_indexer_is_skipped_others_still_searched() {
    let mut l = limits(5, 5);
    l.per_indexer.insert(1, (Some(1), None));
    let e = Env::new(l);
    let c = e.client();
    assert!(c.search_text("a", &[]).unwrap().skipped.is_empty());
    let out = c.search_text("b", &[]).unwrap();
    assert_eq!(out.skipped, [(1, SkipReason::BudgetExhausted { limit: 1 })]);
    let last = e
        .mock
        .seen()
        .into_iter()
        .rfind(|s| s.target.contains("/search"))
        .unwrap();
    assert!(last.target.contains("indexerIds=2") && !last.target.contains("indexerIds=1"));
}

#[test]
fn grab_budget_is_exhausted_without_a_call() {
    let e = Env::new(limits(9, 1));
    e.mock
        .route("/1/download", vec![reply(200, fixture("download.nzb"))]);
    let c = e.client();
    let r = c
        .search_tv(&MediaId::Tvdb(1), None, None)
        .unwrap()
        .results
        .remove(0);
    let nzb = c.download_nzb(&r).unwrap();
    assert!(String::from_utf8(nzb).unwrap().contains("<nzb"));
    let err = c.download_nzb(&r).unwrap_err();
    assert!(
        matches!(
            err,
            IndexerError::BudgetExhausted {
                indexer_id: 1,
                kind: BudgetKind::Grabs,
                limit: 1
            }
        ),
        "{err:?}"
    );
    assert_eq!(e.mock.count("/1/download"), 1);
}

#[test]
fn budget_persists_across_restart_and_resets_next_day() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("sub/budget.json");
    let e = Env::new(limits(1, 5));
    {
        let c = e.client_at(&path);
        c.search_text("a", &[]).unwrap();
    }
    let c = e.client_at(&path); // "restart"
    assert_eq!(c.budget().usage(1).hits, 1);
    assert!(matches!(
        c.search_text("b", &[]),
        Err(IndexerError::BudgetExhausted { .. })
    ));
    // The next UTC day starts afresh.
    e.clock.store(T0 + 86_400, Ordering::SeqCst);
    let c = e.client_at(&path);
    assert_eq!(c.budget().usage(1).hits, 0);
    c.search_text("c", &[]).unwrap();
}

#[test]
fn corrupt_budget_file_is_an_error_not_a_reset() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("budget.json");
    std::fs::write(&path, b"{ not json").unwrap();
    let r = BudgetStore::open(&path, BudgetLimits::default(), system_clock());
    assert!(matches!(r, Err(IndexerError::Store(_))));
}

// ---- 429 and limit-reached back-off ------------------------------------

#[test]
fn http_429_is_typed_and_backs_off_without_sleeping() {
    let e = Env::new(limits(50, 5));
    let mut rl = reply(429, "slow down");
    rl.headers.push(("Retry-After".into(), "120".into()));
    e.mock.route(
        "/api/v1/search",
        vec![rl, reply(200, search_fixture(&e.mock))],
    );
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("budget.json");
    let c = e.client_at(&path);

    let err = c.search_text("a", &[]).unwrap_err();
    match err {
        IndexerError::RateLimited {
            ref indexer_ids,
            retry_after_secs,
        } => {
            assert_eq!(indexer_ids, &[1, 2]);
            assert_eq!(retry_after_secs, 120);
        }
        other => panic!("{other:?}"),
    }
    let calls = e.mock.count("/api/v1/search");

    // Backed off: typed error, no request.
    let err = c.search_text("a", &[]).unwrap_err();
    assert!(
        matches!(err, IndexerError::BackedOff { until_unix, .. } if until_unix == T0 + 120),
        "{err:?}"
    );
    assert_eq!(e.mock.count("/api/v1/search"), calls);

    // The back-off survives a restart.
    let c = e.client_at(&path);
    assert!(matches!(
        c.search_text("a", &[]),
        Err(IndexerError::BackedOff { .. })
    ));

    // And ends when the clock passes it.
    e.clock.store(T0 + 121, Ordering::SeqCst);
    assert_eq!(c.search_text("a", &[]).unwrap().results.len(), 2);
}

#[test]
fn http_429_without_retry_after_uses_the_default_backoff() {
    let mut l = limits(50, 5);
    l.backoff_secs = 900;
    let e = Env::new(l);
    e.mock.route("/api/v1/search", vec![reply(429, "")]);
    let c = e.client();
    assert!(matches!(
        c.search_text("a", &[]),
        Err(IndexerError::RateLimited {
            retry_after_secs: 900,
            ..
        })
    ));
}

#[test]
fn limit_reached_replies_are_typed_and_back_off_the_indexer() {
    let e = Env::new(limits(50, 50));
    // Newznab-style error on HTTP 200 for a download, and an error status for another.
    e.mock.route(
        "/1/download",
        vec![reply(
            200,
            r#"<?xml version="1.0"?><error code="500" description="Request limit reached"/>"#,
        )],
    );
    e.mock.route(
        "/2/download",
        vec![reply(400, "Daily grab limit has been reached")],
    );
    let c = e.client();
    let rs = c.search_tv(&MediaId::Tvdb(1), None, None).unwrap().results;
    let err = c.download_nzb(&rs[0]).unwrap_err();
    assert!(
        matches!(err, IndexerError::LimitReached { ref indexer_ids, .. } if indexer_ids == &[1]),
        "{err:?}"
    );
    assert!(matches!(
        c.download_nzb(&rs[0]),
        Err(IndexerError::BackedOff { indexer_id: 1, .. })
    ));
    assert_eq!(
        e.mock.count("/1/download"),
        1,
        "backed-off indexer gets no second request"
    );

    let err = c.download_nzb(&rs[1]).unwrap_err();
    assert!(
        matches!(err, IndexerError::LimitReached { ref indexer_ids, .. } if indexer_ids == &[2]),
        "{err:?}"
    );
    // Indexer 2 backed off; search skips 2 but still asks 1... which is backed off too.
    assert!(matches!(
        c.search_text("x", &[]),
        Err(IndexerError::BackedOff { .. })
    ));
}

#[test]
fn a_non_nzb_download_is_typed() {
    let e = Env::new(limits(5, 5));
    e.mock
        .route("/1/download", vec![reply(200, "<html>login</html>")]);
    let c = e.client();
    let r = c
        .search_tv(&MediaId::Tvdb(1), None, None)
        .unwrap()
        .results
        .remove(0);
    assert!(matches!(c.download_nzb(&r), Err(IndexerError::NotNzb)));
}

// ---- redaction ----------------------------------------------------------

#[test]
fn keys_and_download_urls_are_redacted() {
    let e = Env::new(limits(5, 5));
    let c = e.client();
    let out = c.search_tv(&MediaId::Tvdb(1), None, None).unwrap();

    // Debug output of everything that holds a secret.
    let dbg = format!(
        "{:?} {:?} {:?} {:?}",
        e.settings, c, out, e.settings.api_key
    );
    for secret in [KEY, "SECRETINDEXERKEY"] {
        assert!(!dbg.contains(secret), "leaked {secret} in {dbg}");
    }
    assert!(!format!("{}", e.settings.api_key).contains(KEY));

    // The status view says whether a key is set, not what it is.
    let st = e.settings.status();
    assert!(st.api_key_set);
    assert!(!format!("{st:?}").contains(KEY));

    // An error body that echoes the key is scrubbed.
    e.mock.route(
        "/api/v1/indexer",
        vec![reply(
            500,
            format!("boom key={KEY} http://h/x?apikey=SECRETINDEXERKEY&link=1"),
        )],
    );
    let err = c.indexers().unwrap_err().to_string();
    assert!(err.contains("500"));
    assert!(
        !err.contains(KEY) && !err.contains("SECRETINDEXERKEY"),
        "{err}"
    );

    // A transport failure names no key either (dead port).
    let dead = TcpListener::bind("127.0.0.1:0").unwrap();
    let dead_url = format!("http://{}", dead.local_addr().unwrap());
    drop(dead);
    let mut s = e.settings.clone();
    s.url = dead_url;
    let c2 = ProwlarrClient::new(&s, BudgetStore::in_memory(limits(5, 5), e.clock()));
    let err = c2.system_version().unwrap_err();
    assert!(matches!(err, IndexerError::Transport(_)));
    assert!(!err.to_string().contains(KEY));
}

#[test]
fn redact_masks_known_credential_shapes() {
    assert_eq!(redact("a SECRET b", "SECRET"), "a <redacted> b");
    assert_eq!(
        redact("GET http://h/1/download?apikey=abc&link=z", ""),
        "GET http://h/1/download?apikey=<redacted>&link=z"
    );
    assert_eq!(
        redact("?API_KEY=x&token=y", ""),
        "?API_KEY=<redacted>&token=<redacted>"
    );
    assert_eq!(redact("nothing here", "k"), "nothing here");
}

// ---- settings -----------------------------------------------------------

fn pairs(v: &[(&str, &str)]) -> Vec<(String, String)> {
    v.iter()
        .map(|(k, v)| (k.to_string(), v.to_string()))
        .collect()
}

#[test]
fn settings_env_overrides_the_store() {
    let stored = pairs(&[
        (KEY_URL, "http://stored:9696/"),
        (KEY_API_KEY, "storedkey"),
        (KEY_HITS, "11"),
        ("indexer.budget.7.grabs_per_day", "2"),
        ("indexer.budget.7.hits_per_day", "3"),
    ]);
    let env: HashMap<&str, &str> = [(ENV_URL, "https://env:9696"), (ENV_GRABS, "4")].into();
    let s = ProwlarrSettings::resolve(&stored, |n| env.get(n).map(|v| v.to_string()))
        .unwrap()
        .unwrap();
    assert_eq!(s.url, "https://env:9696");
    assert_eq!(s.api_key.expose(), "storedkey");
    assert_eq!(s.budget.hits_per_day, 11);
    assert_eq!(s.budget.grabs_per_day, 4);
    assert_eq!(s.budget.hits_for(7), 3);
    assert_eq!(s.budget.grabs_for(7), 2);
    assert_eq!(s.budget.hits_for(8), 11);
    assert_eq!(s.budget.backoff_secs, DEFAULT_BACKOFF_SECS);
}

#[test]
fn settings_defaults_are_conservative_and_absent_is_none() {
    assert!(ProwlarrSettings::resolve(&[], |_| None).unwrap().is_none());
    let s = ProwlarrSettings::resolve(&pairs(&[(KEY_URL, "http://p"), (KEY_API_KEY, "k")]), |_| {
        None
    })
    .unwrap()
    .unwrap();
    assert_eq!(s.budget.hits_per_day, DEFAULT_HITS_PER_DAY);
    assert_eq!(s.budget.grabs_per_day, DEFAULT_GRABS_PER_DAY);
    const { assert!(DEFAULT_GRABS_PER_DAY <= 10 && DEFAULT_HITS_PER_DAY <= 50) };
}

#[test]
fn settings_half_configured_or_malformed_is_an_error() {
    let half = pairs(&[(KEY_URL, "http://p")]);
    assert!(matches!(
        ProwlarrSettings::resolve(&half, |_| None),
        Err(IndexerError::Config(_))
    ));
    let bad_url = pairs(&[(KEY_URL, "ftp://p"), (KEY_API_KEY, "k")]);
    assert!(matches!(
        ProwlarrSettings::resolve(&bad_url, |_| None),
        Err(IndexerError::Config(_))
    ));
    let bad_n = pairs(&[
        (KEY_URL, "http://p"),
        (KEY_API_KEY, "k"),
        (KEY_HITS, "many"),
    ]);
    assert!(matches!(
        ProwlarrSettings::resolve(&bad_n, |_| None),
        Err(IndexerError::Config(_))
    ));
}
