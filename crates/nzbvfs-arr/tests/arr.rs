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

fn fixture_in(dir: &str, name: &str) -> String {
    let p = format!(
        "{}/../../tools/arr-sync/tests/fixtures/{dir}/{name}",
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

fn t1_parses(dir: &str, episode_series: i64, series_count: usize, tags: usize) {
    let (url, _) = mock(vec![
        (
            "GET /api/v3/series",
            200,
            fixture_in(dir, "series_disk.json"),
        ),
        ("GET /api/v3/tag", 200, fixture_in(dir, "tags_disk.json")),
        (
            "GET /api/v3/episode",
            200,
            fixture_in(dir, "episodes_disk.json"),
        ),
        (
            "GET /api/v3/episodefile",
            200,
            fixture_in(dir, "episodefiles_disk.json"),
        ),
    ]);
    let c = SonarrV3::new(inst(&url, Side::Nzb));
    let series = c.list_series().unwrap();
    assert_eq!(series.len(), series_count);
    assert_eq!(series[0]["title"], "Breaking Bad");
    assert_eq!(c.list_tags().unwrap().len(), tags);
    assert!(!c.list_episodes(episode_series).unwrap().is_empty());
    assert!(!c.list_episode_files(episode_series).unwrap().is_empty());
}

// T1
#[test]
fn t1_parses_v4_payloads() {
    t1_parses("sonarr_v4", 1, 4, 3);
}

// T1 against the v5 recordings
#[test]
fn t1_parses_v5_payloads() {
    t1_parses("sonarr_v5", 1, 4, 3);
}

#[test]
fn t1_v5_nzb_payloads_parse() {
    let (url, _) = mock(vec![
        (
            "GET /api/v3/series",
            200,
            fixture_in("sonarr_v5", "series_nzb.json"),
        ),
        (
            "GET /api/v3/episode",
            200,
            fixture_in("sonarr_v5", "episodes_nzb.json"),
        ),
    ]);
    let c = SonarrV3::new(inst(&url, Side::Nzb));
    assert_eq!(c.list_series().unwrap().len(), 4);
    assert!(!c.list_episodes(4).unwrap().is_empty());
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

// T9: Radarr client
#[test]
fn t9_radarr_version_check() {
    assert_eq!(parse_radarr_version("5.14.0.9383").unwrap().major, 5);
    assert_eq!(parse_radarr_version("4.7.5").unwrap().major, 4);
    assert!(parse_radarr_version("3.2.2").is_err());
    assert!(parse_radarr_version("7.0.0").is_err());
    assert!(parse_radarr_version("x").is_err());
    let (url, _) = mock(vec![(
        "GET /api/v3/system/status",
        200,
        json!({"appName": "Radarr", "version": "5.14.0"}).to_string(),
    )]);
    assert_eq!(
        detect_radarr_version(&inst(&url, Side::Disk))
            .unwrap()
            .major,
        5
    );
}

#[test]
fn t9_radarr_closed_gate_blocks_every_write() {
    let (url, seen) = mock(vec![("GET /api/v3/movie", 200, "[]".into())]);
    let c = RadarrV3::new(inst(&url, Side::Disk));
    assert!(!c.writes_allowed());
    let movie = json!({"id": 3, "monitored": true});
    assert!(c.update_movie(&movie).unwrap().is_skipped());
    assert!(c.set_movie_monitored(&movie, false).unwrap().is_skipped());
    assert!(c.delete_movie_file(9).unwrap().is_skipped());
    assert!(c.search_movies(&[3]).unwrap().is_skipped());
    assert_eq!(c.skipped_writes(), 4);
    assert!(c.list_movies().unwrap().is_empty());
    let s = seen.lock().unwrap();
    assert_eq!(*s, vec![("GET".to_string(), "/api/v3/movie".to_string())]);
}

#[test]
fn t9_radarr_nzb_writes_full_resource() {
    let (url, seen) = mock(vec![("PUT /api/v3/movie/3", 200, "{\"id\":3}".into())]);
    let c = RadarrV3::new(inst(&url, Side::Nzb));
    assert!(
        !c.set_movie_monitored(&json!({"id": 3}), false)
            .unwrap()
            .is_skipped()
    );
    assert_eq!(seen.lock().unwrap().len(), 1);
}

fn profile_json() -> Value {
    json!([{
        "id": 1, "name": "HD", "upgradeAllowed": true, "cutoff": 3,
        "items": [
            {"quality": {"id": 4, "name": "HDTV-720p"}, "items": [], "allowed": false},
            {"id": 1000, "name": "WEB 1080p", "allowed": true, "items": [
                {"quality": {"id": 15, "name": "WEBRip-1080p"}, "items": [], "allowed": true},
                {"quality": {"id": 3, "name": "WEBDL-1080p"}, "items": [], "allowed": true}
            ]}
        ]
    }])
}

#[test]
fn quality_reads_are_gets_and_work_through_a_closed_gate() {
    let defs = json!([{"id": 3, "quality": {"id": 3, "name": "WEBDL-1080p"},
        "minSize": 2.0, "maxSize": 20.0, "preferredSize": 10.0}]);
    let parse = json!({"title": "Show.S01E02.1080p.WEB-DL-GRP",
        "parsedEpisodeInfo": {"seriesTitle": "Show", "seasonNumber": 1, "episodeNumbers": [2]}});
    let (url, seen) = mock(vec![
        (
            "GET /api/v3/qualityprofile",
            200,
            profile_json().to_string(),
        ),
        ("GET /api/v3/qualitydefinition", 200, defs.to_string()),
        ("GET /api/v3/parse", 200, parse.to_string()),
    ]);
    // Disk side: writes are closed, reads still work.
    let c = SonarrV3::new(inst(&url, Side::Disk));
    assert!(!c.writes_allowed());
    assert_eq!(c.quality_profiles().unwrap()[0]["name"], "HD");
    assert_eq!(c.quality_definitions().unwrap()[0]["maxSize"], 20.0);
    let p = c.parse_title("Show.S01E02 1080p WEB-DL-GRP").unwrap();
    assert_eq!(p["parsedEpisodeInfo"]["seriesTitle"], "Show");
    let seen = seen.lock().unwrap();
    assert!(seen.iter().all(|(m, _)| m == "GET"));
    // The title is percent-encoded in the query.
    assert!(
        seen.iter()
            .any(|(_, t)| t.starts_with("/api/v3/parse?title=Show.S01E02%201080p"))
    );
    assert_eq!(c.skipped_writes(), 0);
}

#[test]
fn radarr_quality_reads_and_non_object_parse_is_a_shape_error() {
    let (url, _) = mock(vec![
        (
            "GET /api/v3/qualityprofile",
            200,
            profile_json().to_string(),
        ),
        ("GET /api/v3/qualitydefinition", 200, "[]".into()),
        ("GET /api/v3/parse", 200, "[]".into()),
    ]);
    let c = RadarrV3::new(inst(&url, Side::Nzb));
    assert_eq!(c.quality_profiles().unwrap().len(), 1);
    assert!(c.quality_definitions().unwrap().is_empty());
    assert!(matches!(c.parse_title("x"), Err(ArrError::Shape { .. })));
}

#[test]
fn t9_radarr_add_movie_disk_side_refuses_the_write() {
    let (url, seen) = mock(vec![("POST /api/v3/movie", 201, "{\"id\":9}".into())]);
    let c = RadarrV3::new(inst(&url, Side::Disk));
    let disk = json!({"id": 42, "tmdbId": 603, "title": "The Matrix", "path": "/mnt/disk/m"});
    assert!(c.add_movie(&disk, 4, "/srv/nzb").unwrap().is_skipped());
    assert_eq!(c.skipped_writes(), 1);
    // Nothing reached the wire: the closed gate sends no POST.
    assert!(seen.lock().unwrap().is_empty());
}

#[test]
fn t9_radarr_add_movie_nzb_side_posts_the_disk_body() {
    let (url, seen) = mock(vec![("POST /api/v3/movie", 201, "{\"id\":9}".into())]);
    let c = RadarrV3::new(inst(&url, Side::Nzb));
    let disk = json!({"id": 42, "tmdbId": 603, "title": "The Matrix", "path": "/mnt/disk/m"});
    let added = c
        .add_movie(&disk, 4, "/srv/nzb")
        .unwrap()
        .applied()
        .unwrap();
    assert_eq!(added["id"], 9);
    let seen = seen.lock().unwrap();
    assert_eq!(
        *seen,
        vec![("POST".to_string(), "/api/v3/movie".to_string())]
    );
}
