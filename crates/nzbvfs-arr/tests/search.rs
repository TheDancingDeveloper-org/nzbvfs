//! Request-body tests for the batched search commands (WI-4939):
//! Sonarr `SeriesSearch` and Radarr `MoviesSearch`, and the disk-side refusal.

use nzbvfs_arr::*;
use serde_json::{Value, json};
use std::collections::HashMap;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpListener;
use std::sync::{Arc, Mutex};

/// One request as the mock saw it: method, target (path plus query), body.
#[derive(Debug, Clone, PartialEq)]
struct Req {
    method: String,
    target: String,
    body: String,
}

type Seen = Arc<Mutex<Vec<Req>>>;

/// Mock arr over a real socket. Routes are "METHOD /path" -> (status, body).
/// Unknown routes answer 404, and every request is recorded with its body.
fn mock(routes: Vec<(&str, u16, String)>) -> (String, Seen) {
    let routes: HashMap<String, (u16, String)> = routes
        .into_iter()
        .map(|(k, s, b)| (k.to_string(), (s, b)))
        .collect();
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let seen: Seen = Arc::default();
    let log = seen.clone();
    std::thread::spawn(move || {
        for stream in listener.incoming() {
            let Ok(mut s) = stream else { break };
            let mut r = BufReader::new(s.try_clone().unwrap());
            let mut line = String::new();
            r.read_line(&mut line).unwrap();
            let mut p = line.split_whitespace();
            let (m, target) = (p.next().unwrap().to_string(), p.next().unwrap().to_string());
            let mut len = 0usize;
            loop {
                let mut h = String::new();
                r.read_line(&mut h).unwrap();
                if h.trim().is_empty() {
                    break;
                }
                if let Some(v) = h.to_ascii_lowercase().strip_prefix("content-length:") {
                    len = v.trim().parse().unwrap();
                }
            }
            let mut body = vec![0; len];
            r.read_exact(&mut body).unwrap();
            log.lock().unwrap().push(Req {
                method: m.clone(),
                target: target.clone(),
                body: String::from_utf8(body).unwrap(),
            });
            let path = target.split('?').next().unwrap();
            let (st, b) = routes
                .get(&format!("{m} {path}"))
                .cloned()
                .unwrap_or((404, "{}".into()));
            let _ = write!(
                s,
                "HTTP/1.1 {st} X\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{b}",
                b.len()
            );
        }
    });
    (url, seen)
}

fn inst(url: &str, side: Side) -> Instance {
    Instance::new("t", url, "k", side)
}

fn command_reply() -> String {
    json!({"id": 9, "name": "ignored"}).to_string()
}

// --- Sonarr: SeriesSearch -------------------------------------------------

#[test]
fn sonarr_series_search_body_names_command_and_series() {
    let (url, seen) = mock(vec![("POST /api/v3/command", 201, command_reply())]);
    let c = SonarrV3::new(inst(&url, Side::Nzb));
    let out = c.search_series(42).unwrap().applied().unwrap();
    assert_eq!(out["id"], json!(9));

    let s = seen.lock().unwrap();
    assert_eq!(s.len(), 1);
    assert_eq!(s[0].method, "POST");
    assert_eq!(s[0].target, "/api/v3/command");
    let body: Value = serde_json::from_str(&s[0].body).unwrap();
    assert_eq!(body, json!({"name": "SeriesSearch", "seriesId": 42}));
}

#[test]
fn sonarr_series_search_refused_on_disk_sends_nothing() {
    let (url, seen) = mock(vec![("POST /api/v3/command", 201, command_reply())]);
    let c = SonarrV3::new(inst(&url, Side::Disk));
    assert!(!c.writes_allowed());
    let r = c.search_series(42).unwrap();
    assert!(r.is_skipped());
    assert_eq!(r.applied(), None);
    assert_eq!(c.skipped_writes(), 1);
    assert_eq!(
        c.skipped_log(),
        vec![("POST".to_string(), "/command".to_string())]
    );
    assert!(
        seen.lock().unwrap().is_empty(),
        "no request may leave the disk gate"
    );
}

#[test]
fn sonarr_series_search_error_is_reported_not_faked() {
    let (url, _) = mock(vec![(
        "POST /api/v3/command",
        400,
        json!({"message": "bad"}).to_string(),
    )]);
    let c = SonarrV3::new(inst(&url, Side::Nzb));
    assert!(matches!(
        c.search_series(42),
        Err(ArrError::Api { status: 400, .. })
    ));
}

// --- Radarr: MoviesSearch -------------------------------------------------

#[test]
fn radarr_movies_search_body_names_command_and_ids() {
    let (url, seen) = mock(vec![("POST /api/v3/command", 201, command_reply())]);
    let c = RadarrV3::new(inst(&url, Side::Nzb));
    let out = c.search_movies(&[3, 7, 11]).unwrap().applied().unwrap();
    assert_eq!(out["id"], json!(9));

    let s = seen.lock().unwrap();
    assert_eq!(s.len(), 1);
    assert_eq!(s[0].method, "POST");
    assert_eq!(s[0].target, "/api/v3/command");
    let body: Value = serde_json::from_str(&s[0].body).unwrap();
    assert_eq!(
        body,
        json!({"name": "MoviesSearch", "movieIds": [3, 7, 11]})
    );
}

#[test]
fn radarr_movies_search_refused_on_disk_sends_nothing() {
    let (url, seen) = mock(vec![("POST /api/v3/command", 201, command_reply())]);
    let c = RadarrV3::new(inst(&url, Side::Disk));
    assert!(c.search_movies(&[3, 7]).unwrap().is_skipped());
    assert_eq!(c.skipped_writes(), 1);
    assert!(
        seen.lock().unwrap().is_empty(),
        "no request may leave the disk gate"
    );
}
