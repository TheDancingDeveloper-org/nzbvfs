//! Plex folder refresh (gh-168): path mapping, delay, debounce and dedup,
//! retries, off by default, and the token never in the URL or the logs. A
//! fake Plex HTTP server and a manual clock; no test sleeps.

use std::io::{BufRead, BufReader, Write};
use std::net::TcpListener;
use std::sync::atomic::{AtomicU16, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Duration;

use nzbvfs_ready::plex_refresh::{
    Clock, HttpPlex, PlexConfig, RefreshQueue, parse_scanning, parse_sections, urlencode,
};

const TOKEN: &str = "s3cr3t-plex-token";

#[derive(Debug, Clone)]
struct Seen {
    line: String,
    token_header: Option<String>,
}

struct Plex {
    base: String,
    seen: Arc<Mutex<Vec<Seen>>>,
    status: Arc<AtomicU16>,
    /// What `/activities` lists; those requests are not recorded in `seen`.
    activities: Arc<Mutex<String>>,
}

fn fake_plex() -> Plex {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let seen = Arc::new(Mutex::new(Vec::new()));
    let status = Arc::new(AtomicU16::new(200));
    let activities = Arc::new(Mutex::new(String::new()));
    let (log, code, running) = (seen.clone(), status.clone(), activities.clone());
    std::thread::spawn(move || {
        for stream in listener.incoming() {
            let Ok(mut stream) = stream else { break };
            let mut reader = BufReader::new(stream.try_clone().unwrap());
            let mut line = String::new();
            reader.read_line(&mut line).unwrap();
            let mut token_header = None;
            loop {
                let mut header = String::new();
                reader.read_line(&mut header).unwrap();
                let header = header.trim();
                if header.is_empty() {
                    break;
                }
                let (name, value) = header.split_once(':').unwrap();
                if name.eq_ignore_ascii_case("x-plex-token") {
                    token_header = Some(value.trim().to_string());
                }
            }
            if line.starts_with("GET /activities ") {
                assert_eq!(token_header.as_deref(), Some(TOKEN));
                let body = format!(
                    r#"{{"MediaContainer":{{"Activity":[{}]}}}}"#,
                    running.lock().unwrap()
                );
                let _ = write!(
                    stream,
                    "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                );
                continue;
            }
            log.lock().unwrap().push(Seen {
                line: line.trim().to_string(),
                token_header,
            });
            let code = code.load(Ordering::SeqCst);
            let _ = write!(
                stream,
                "HTTP/1.1 {code} X\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
            );
        }
    });
    Plex {
        base,
        seen,
        status,
        activities,
    }
}

#[derive(Default)]
struct Manual(Mutex<Duration>);

impl Manual {
    fn advance(&self, by: Duration) {
        *self.0.lock().unwrap() += by;
    }
}

impl Clock for Manual {
    fn now(&self) -> Duration {
        *self.0.lock().unwrap()
    }
}

fn config(base: &str) -> PlexConfig {
    PlexConfig {
        base_url: base.to_string(),
        token: TOKEN.to_string(),
        sections: parse_sections("Movies=13,TV=14").unwrap(),
        path_prefix: "/mnt/nzbvfs-ready/ready".into(),
        delay: Duration::from_secs(960),
        debounce: Duration::from_secs(30),
        retry_delay: Duration::from_secs(60),
        max_attempts: 3,
        timeout: Duration::from_secs(5),
    }
}

fn queue(plex: &Plex) -> (RefreshQueue, Arc<Manual>) {
    let config = config(&plex.base);
    let clock = Arc::new(Manual::default());
    let sender = Arc::new(HttpPlex::new(&config));
    (RefreshQueue::new(config, clock.clone(), sender), clock)
}

const MIN: Duration = Duration::from_secs(60);

struct Capture(Mutex<Vec<String>>);

impl log::Log for Capture {
    fn enabled(&self, _: &log::Metadata) -> bool {
        true
    }
    fn log(&self, record: &log::Record) {
        self.0.lock().unwrap().push(format!("{}", record.args()));
    }
    fn flush(&self) {}
}

fn logs() -> &'static Capture {
    static LOGS: OnceLock<&'static Capture> = OnceLock::new();
    LOGS.get_or_init(|| {
        let logger: &'static Capture = Box::leak(Box::new(Capture(Mutex::new(Vec::new()))));
        log::set_logger(logger).unwrap();
        log::set_max_level(log::LevelFilter::Trace);
        logger
    })
}

#[test]
fn paths_map_to_the_title_folder_section_and_plex_path() {
    let config = config("http://plex:32400");
    assert_eq!(
        config.map("/Movies/Dune (2021)/Dune (2021).mkv"),
        Some((
            "/Movies/Dune (2021)".into(),
            13,
            "/mnt/nzbvfs-ready/ready/Movies/Dune (2021)".into()
        ))
    );
    assert_eq!(
        config.map("/TV/Show/Season 01/Show - S01E01.mkv"),
        Some((
            "/TV/Show".into(),
            14,
            "/mnt/nzbvfs-ready/ready/TV/Show".into()
        ))
    );
    assert_eq!(config.map("/Music/Album/x.flac"), None);
    assert_eq!(config.map("/Movies"), None);
    assert_eq!(urlencode("/a b/é&?"), "%2Fa%20b%2F%C3%A9%26%3F");
}

#[test]
fn off_by_default_without_a_plex_url() {
    // The test environment never sets NZBVFS_PLEX_URL.
    assert!(PlexConfig::from_env().unwrap().is_none());
}

#[tokio::test]
async fn sends_once_after_the_delay_deduplicated_with_the_token_in_a_header() {
    let plex = fake_plex();
    let (queue, clock) = queue(&plex);
    queue.queue("/Movies/Dune (2021)/Dune (2021).mkv");
    queue.queue("/Movies/Dune (2021)/other.mkv");
    queue.queue("/TV/Show/Season 01/e1.mkv");
    queue.queue("/Music/x/y.flac");
    assert_eq!(queue.len(), 2);

    clock.advance(15 * MIN);
    assert_eq!(queue.run_due().await.sent, 0);
    assert!(plex.seen.lock().unwrap().is_empty());

    clock.advance(2 * MIN);
    assert_eq!(queue.run_due().await.sent, 2);
    assert!(queue.is_empty());
    assert_eq!(queue.run_due().await.sent, 0);

    let seen = plex.seen.lock().unwrap().clone();
    assert_eq!(seen.len(), 2);
    let lines: Vec<&str> = seen.iter().map(|s| s.line.as_str()).collect();
    assert!(lines.contains(&"GET /library/sections/13/refresh?path=%2Fmnt%2Fnzbvfs-ready%2Fready%2FMovies%2FDune%20%282021%29 HTTP/1.1"));
    assert!(lines.contains(
        &"GET /library/sections/14/refresh?path=%2Fmnt%2Fnzbvfs-ready%2Fready%2FTV%2FShow HTTP/1.1"
    ));
    for request in &seen {
        assert_eq!(request.token_header.as_deref(), Some(TOKEN));
        assert!(!request.line.contains(TOKEN));
        assert!(!request.line.contains("X-Plex-Token"));
    }
}

#[tokio::test]
async fn requeueing_debounces_without_sending_twice() {
    let plex = fake_plex();
    let (queue, clock) = queue(&plex);
    queue.queue("/TV/Show/Season 01/e1.mkv");
    clock.advance(16 * MIN);
    // Another episode lands just as the delay ends: wait out the quiet window.
    queue.queue("/TV/Show/Season 01/e2.mkv");
    assert_eq!(queue.run_due().await.sent, 0);
    clock.advance(Duration::from_secs(31));
    assert_eq!(queue.run_due().await.sent, 1);
    assert_eq!(plex.seen.lock().unwrap().len(), 1);
}

#[tokio::test]
async fn failures_retry_a_bounded_number_of_times_and_log_the_path_not_the_token() {
    let logger = logs();
    let plex = fake_plex();
    plex.status.store(500, Ordering::SeqCst);
    let (queue, clock) = queue(&plex);
    queue.queue("/Movies/Broken (2020)/a.mkv");
    clock.advance(16 * MIN);

    let first = queue.run_due().await;
    assert_eq!((first.retrying, first.dropped), (1, 0));
    // Not retried before the retry delay.
    assert_eq!(queue.run_due().await, Default::default());
    clock.advance(MIN);
    assert_eq!(queue.run_due().await.retrying, 1);
    clock.advance(MIN);
    let last = queue.run_due().await;
    assert_eq!((last.retrying, last.dropped), (0, 1));
    assert!(queue.is_empty());
    assert_eq!(plex.seen.lock().unwrap().len(), 3);

    // After recovery a fresh queue entry succeeds.
    plex.status.store(200, Ordering::SeqCst);
    queue.queue("/Movies/Broken (2020)/a.mkv");
    clock.advance(16 * MIN);
    assert_eq!(queue.run_due().await.sent, 1);

    let lines = logger.0.lock().unwrap().join("\n");
    assert!(lines.contains("Movies/Broken (2020)"), "{lines}");
    assert!(lines.contains("given up after 3 attempts"), "{lines}");
    assert!(!lines.contains(TOKEN), "{lines}");
    assert!(!format!("{:?}", config("http://plex")).contains(TOKEN));
}

#[tokio::test]
async fn due_folders_wait_while_plex_scans_a_library() {
    let plex = fake_plex();
    let (queue, clock) = queue(&plex);
    queue.queue("/Movies/Ida (2023)/Ida.mkv");
    // Plex accepts a refresh during a scan of any section, then drops it.
    *plex.activities.lock().unwrap() =
        r#"{"type":"library.update.section","title":"Scanning TV Shows"}"#.into();
    for _ in 0..5 {
        clock.advance(20 * MIN);
        let report = queue.run_due().await;
        assert_eq!((report.sent, report.held), (0, 1));
    }
    assert!(plex.seen.lock().unwrap().is_empty());

    // Other work does not hold it.
    *plex.activities.lock().unwrap() = r#"{"type":"media.generate.credits"}"#.into();
    let report = queue.run_due().await;
    assert_eq!((report.sent, report.held), (1, 0));
    assert_eq!(plex.seen.lock().unwrap().len(), 1);
    assert!(queue.is_empty());
}

#[test]
fn reads_a_scan_out_of_the_activities() {
    assert_eq!(
        parse_scanning(r#"{"MediaContainer":{"size":0}}"#),
        Ok(false)
    );
    assert!(parse_scanning("<xml/>").is_err());
}

#[tokio::test]
async fn a_change_during_a_plex_scan_waits_out_the_full_delay() {
    let plex = fake_plex();
    let (queue, clock) = queue(&plex);
    queue.queue("/TV/Show/Season 01/e1.mkv");
    queue.queue("/TV/Other/Season 01/e1.mkv");
    *plex.activities.lock().unwrap() = r#"{"type":"library.update.section"}"#.into();
    clock.advance(70 * MIN);
    assert_eq!(queue.run_due().await.held, 2);
    // The consumer's dir cache may still hide this one when the scan ends.
    queue.queue("/TV/Show/Season 01/e2.mkv");
    plex.activities.lock().unwrap().clear();
    clock.advance(MIN);
    assert_eq!(queue.run_due().await.sent, 1);
    clock.advance(15 * MIN);
    assert_eq!(queue.run_due().await.sent, 1);
    assert!(queue.is_empty());
}
