use nzbvfs_arr::*;
use serde_json::{Value, json};
use std::collections::HashMap;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpListener;
use std::sync::{Arc, Mutex};

type Seen = Arc<Mutex<Vec<(String, String)>>>;

/// Mock arr over a real socket. Routes are "METHOD /path" (no query) -> (status, body).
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
            log.lock().unwrap().push((m.clone(), target.clone()));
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

fn fixture(name: &str) -> String {
    let p = format!(
        "{}/../../tools/arr-sync/tests/fixtures/sonarr_v4/{name}",
        env!("CARGO_MANIFEST_DIR")
    );
    std::fs::read_to_string(p).unwrap()
}

fn inst(url: &str, side: Side) -> Instance {
    Instance::new("t", url, "k", side)
}

fn status(v: &str) -> String {
    json!({"appName": "Sonarr", "version": v}).to_string()
}

// T1
#[test]
fn t1_parses_v4_payloads() {
    let (url, _) = mock(vec![
        ("GET /api/v3/series", 200, fixture("series_disk.json")),
        ("GET /api/v3/tag", 200, fixture("tags_disk.json")),
        ("GET /api/v3/episode", 200, fixture("episodes_disk.json")),
        (
            "GET /api/v3/episodefile",
            200,
            fixture("episodefiles_disk.json"),
        ),
    ]);
    let c = SonarrV3::new(inst(&url, Side::Nzb));
    let series = c.list_series().unwrap();
    assert_eq!(series.len(), 4);
    assert_eq!(series[0]["title"], "Breaking Bad");
    assert_eq!(c.list_tags().unwrap().len(), 3);
    assert!(!c.list_episodes(1).unwrap().is_empty());
    assert!(!c.list_episode_files(1).unwrap().is_empty());
}

#[test]
fn t1_writes_send_full_resources() {
    let (url, seen) = mock(vec![
        (
            "PUT /api/v3/episode/101",
            200,
            json!({"id": 101, "monitored": true}).to_string(),
        ),
        ("POST /api/v3/command", 201, json!({"id": 9}).to_string()),
        ("DELETE /api/v3/episodefile/5", 200, "{}".into()),
        ("POST /api/v3/history/failed/7", 200, "{}".into()),
    ]);
    let c = SonarrV3::new(inst(&url, Side::Nzb));
    c.set_episode_monitored(&json!({"id": 101, "monitored": false}), true)
        .unwrap();
    c.search_episodes(&[101]).unwrap();
    c.delete_episode_file(5).unwrap();
    c.mark_grab_failed(7).unwrap();
    assert_eq!(seen.lock().unwrap().len(), 4);
}

// T2
#[test]
fn t2_version_detection() {
    let (v4, _) = mock(vec![(
        "GET /api/v3/system/status",
        200,
        status("4.0.20.3014"),
    )]);
    let (v5, _) = mock(vec![("GET /api/v3/system/status", 200, status("5.1.0.1"))]);
    let (old, _) = mock(vec![(
        "GET /api/v3/system/status",
        200,
        status("3.0.10.1567"),
    )]);
    let (none, _) = mock(vec![("GET /api/v3/system/status", 200, "{}".into())]);
    assert_eq!(
        detect_version(&inst(&v4, Side::Disk)).unwrap(),
        ArrVersion::V4
    );
    assert_eq!(
        detect_version(&inst(&v5, Side::Nzb)).unwrap(),
        ArrVersion::V5
    );
    // A mixed pair is allowed.
    assert_eq!(
        detect_pair(&inst(&v4, Side::Disk), &inst(&v5, Side::Nzb)).unwrap(),
        (ArrVersion::V4, ArrVersion::V5)
    );
    let e = detect_version(&inst(&old, Side::Disk))
        .unwrap_err()
        .to_string();
    assert!(e.contains("older than v4"), "{e}");
    let e = detect_version(&inst(&none, Side::Disk))
        .unwrap_err()
        .to_string();
    assert!(e.contains("no version"), "{e}");
    // Too old on either side fails the pair.
    assert!(detect_pair(&inst(&v4, Side::Disk), &inst(&old, Side::Nzb)).is_err());
    assert!(parse_version("garbage").is_err());
    assert!(parse_version("6.0.0.1").is_err());
}

// T3
#[test]
fn t3_closed_gate_blocks_every_write() {
    let (url, seen) = mock(vec![("GET /api/v3/series", 200, "[]".into())]);
    let c = SonarrV3::new(inst(&url, Side::Disk));
    assert!(!c.writes_allowed(), "disk gate must default closed");
    let ep = json!({"id": 1});
    c.create_tag("x").unwrap();
    c.update_series(&json!({"id": 1})).unwrap();
    c.delete_series(1, true).unwrap();
    c.add_series(&json!({"title": "s"})).unwrap();
    c.set_episode_monitored(&ep, true).unwrap();
    c.delete_episode_file(1).unwrap();
    c.search_episodes(&[1]).unwrap();
    c.mark_grab_failed(1).unwrap();
    assert_eq!(c.skipped_writes(), 8);
    assert!(c.create_tag("x").unwrap().is_skipped());
    assert!(c.delete_episode_file(1).unwrap().is_skipped());
    assert!(
        seen.lock().unwrap().is_empty(),
        "no request may reach the disk instance"
    );
    // Reads still pass.
    c.list_series().unwrap();
    assert_eq!(seen.lock().unwrap().len(), 1);
}

#[test]
fn t3_gate_opens_only_when_asked() {
    let (url, seen) = mock(vec![("DELETE /api/v3/episodefile/1", 200, "{}".into())]);
    let c = SonarrV3::new(inst(&url, Side::Disk)).with_allow_writes(true);
    c.delete_episode_file(1).unwrap();
    assert_eq!(c.skipped_writes(), 0);
    assert_eq!(seen.lock().unwrap().len(), 1);
}

#[test]
fn api_error_and_key_redaction() {
    let (url, _) = mock(vec![]);
    let c = SonarrV3::new(inst(&url, Side::Nzb));
    assert!(matches!(
        c.list_series(),
        Err(ArrError::Api { status: 404, .. })
    ));
    assert!(!format!("{:?}", inst(&url, Side::Nzb)).contains("\"k\""));
    let _: Value = json!(null);
}

#[test]
fn skipped_write_is_distinct_not_fake_id() {
    let (url, seen) = mock(vec![]);
    let c = SonarrV3::new(inst(&url, Side::Disk));
    assert_eq!(c.create_tag("x").unwrap(), Written::Skipped);
    assert_eq!(c.search_episodes(&[1]).unwrap().applied(), None);
    assert!(seen.lock().unwrap().is_empty());
}
