//! WI-4664: with sync on in dry-run, the task publishes versions, step and
//! owners; mock arrs on real sockets; no key in the snapshot.

use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpListener;
use std::sync::Arc;
use std::time::{Duration, Instant};

use nzbvfs_catalog::Catalog;
use nzbvfs_sync::{Metrics, SyncConfig, start};

fn mock(series: &str, episodes: &str, version: &'static str) -> String {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let (series, episodes) = (series.to_string(), episodes.to_string());
    std::thread::spawn(move || {
        for stream in listener.incoming() {
            let Ok(mut s) = stream else { break };
            let mut r = BufReader::new(s.try_clone().unwrap());
            let mut line = String::new();
            if r.read_line(&mut line).unwrap_or(0) == 0 {
                continue;
            }
            let target = line.split_whitespace().nth(1).unwrap().to_string();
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
            let out = if target.contains("system/status") {
                format!("{{\"version\":\"{version}\"}}")
            } else if target.contains("/series") {
                series.clone()
            } else if target.contains("/tag") {
                "[]".into()
            } else if target.contains("/episode") {
                episodes.clone()
            } else {
                "[]".into()
            };
            let _ = write!(
                s,
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{out}",
                out.len()
            );
        }
    });
    url
}

#[test]
fn dry_run_publishes_versions_step_and_owners() {
    let series = r#"[{"id":1,"title":"Show","tvdbId":10,"tags":[]}]"#;
    let disk = mock(
        series,
        r#"[{"id":1,"seasonNumber":1,"episodeNumber":1,"monitored":true,"hasFile":true}]"#,
        "4.0.9.2",
    );
    let nzb = mock(
        series,
        r#"[{"id":2,"seasonNumber":1,"episodeNumber":1,"monitored":true,"hasFile":false}]"#,
        "5.1.0.1",
    );
    let pairs = [
        ("NZBVFS_SYNC", "1"),
        ("NZBVFS_SYNC_SONARR_DISK_URL", disk.as_str()),
        ("NZBVFS_SYNC_SONARR_DISK_API_KEY", "secret-disk-key"),
        ("NZBVFS_SYNC_SONARR_NZB_URL", nzb.as_str()),
        ("NZBVFS_SYNC_SONARR_NZB_API_KEY", "secret-nzb-key"),
    ];
    let config = SyncConfig::from_lookup(|n| {
        pairs
            .iter()
            .find(|(k, _)| *k == n)
            .map(|(_, v)| v.to_string())
    })
    .unwrap();
    let catalog = Catalog::open_in_memory().unwrap();
    let handle = start(&config, &catalog, Arc::new(Metrics::new()))
        .unwrap()
        .unwrap();
    let deadline = Instant::now() + Duration::from_secs(20);
    let snap = loop {
        let s = handle.snapshot.read().unwrap().clone().unwrap();
        if !s.owners.is_empty() || Instant::now() > deadline {
            break s;
        }
        std::thread::sleep(Duration::from_millis(50));
    };
    handle
        .stop
        .store(true, std::sync::atomic::Ordering::Relaxed);
    assert_eq!(snap.step, "dry-run");
    assert_eq!(
        snap.arrs,
        vec![
            ("sonarr-disk".to_string(), "4.0.9.2".to_string()),
            ("sonarr-nzb".to_string(), "5.1.0.1".to_string())
        ]
    );
    assert_eq!(snap.owners.len(), 1);
    assert_eq!(snap.owners[0].owner, "disk");
    assert_eq!(snap.owners[0].series, "Show");
    assert!(!format!("{snap:?}").contains("secret"));
}
