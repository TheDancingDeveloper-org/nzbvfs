//! On-request copy glue (WI-4550, Done-means 1): the sync task's request path
//! reads the disk arr and creates on the nzb arr, and does nothing with the flag off.

use std::collections::HashMap;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpListener;
use std::sync::{Arc, Mutex};

use nzbvfs_arr::{CopyOptions, IndexerSecrets};
use nzbvfs_sync::{CopyRequestError, SyncConfig, copy_clients, request_copy};
use serde_json::{Value, json};

const LISTS: [&str; 3] = ["customformat", "qualityprofile", "indexer"];

/// What one fake arr holds, and every request it was sent (method, path).
#[derive(Default)]
struct State {
    lists: HashMap<String, Vec<Value>>,
    naming: Value,
    seen: Vec<(String, String)>,
}

type Shared = Arc<Mutex<State>>;

fn route(state: &Shared, method: &str, path: &str, body: &[u8]) -> (u16, String) {
    let mut st = state.lock().unwrap();
    st.seen.push((method.to_string(), path.to_string()));
    let rest = path.strip_prefix("/api/v3/").unwrap_or("");
    match method {
        "GET" if rest == "config/naming" => (200, st.naming.to_string()),
        "PUT" if rest.starts_with("config/naming/") => {
            st.naming = serde_json::from_slice(body).unwrap();
            (200, st.naming.to_string())
        }
        "GET" if LISTS.contains(&rest) => {
            let list = st.lists.get(rest).cloned().unwrap_or_default();
            (200, Value::Array(list).to_string())
        }
        "POST" if LISTS.contains(&rest) => {
            let mut v: Value = serde_json::from_slice(body).unwrap();
            let list = st.lists.entry(rest.to_string()).or_default();
            v["id"] = json!(list.len() as i64 + 100);
            list.push(v.clone());
            (201, v.to_string())
        }
        _ => (404, "{}".into()),
    }
}

/// Serve one fake arr on a real loopback socket; returns its base URL.
fn serve(state: Shared) -> String {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    std::thread::spawn(move || {
        for stream in listener.incoming() {
            let Ok(mut s) = stream else { break };
            let mut r = BufReader::new(s.try_clone().unwrap());
            let mut line = String::new();
            r.read_line(&mut line).unwrap();
            let mut p = line.split_whitespace();
            let method = p.next().unwrap().to_string();
            let target = p.next().unwrap().to_string();
            let path = target.split('?').next().unwrap().to_string();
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
            let mut body = vec![0u8; len];
            r.read_exact(&mut body).unwrap();
            let (st, out) = route(&state, &method, &path, &body);
            let _ = write!(
                s,
                "HTTP/1.1 {st} X\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{out}",
                out.len()
            );
        }
    });
    url
}

fn new_state() -> Shared {
    Arc::new(Mutex::new(State::default()))
}

/// Sync config with the flag on and both instances at the given URLs.
fn on_config(disk_url: &str, nzb_url: &str) -> SyncConfig {
    let env = [
        ("NZBVFS_SYNC", "1".to_string()),
        ("NZBVFS_SYNC_SONARR_DISK_URL", disk_url.to_string()),
        ("NZBVFS_SYNC_SONARR_DISK_API_KEY", "disk-key".to_string()),
        ("NZBVFS_SYNC_SONARR_NZB_URL", nzb_url.to_string()),
        ("NZBVFS_SYNC_SONARR_NZB_API_KEY", "nzb-key".to_string()),
    ];
    SyncConfig::from_lookup(|name| env.iter().find(|(k, _)| *k == name).map(|(_, v)| v.clone()))
        .expect("valid sync config")
}

fn only(custom_formats: bool, quality_profiles: bool, indexers: bool) -> CopyOptions {
    CopyOptions {
        custom_formats,
        quality_profiles,
        indexers,
        naming: false,
    }
}

/// Disk holds one format and one profile that uses it.
fn disk_with_format_and_profile() -> Shared {
    let s = new_state();
    {
        let mut st = s.lock().unwrap();
        st.lists.insert(
            "customformat".into(),
            vec![json!({"id": 7, "name": "x265", "specifications": []})],
        );
        st.lists.insert(
            "qualityprofile".into(),
            vec![json!({"id": 3, "name": "HD", "cutoff": 4, "items": [],
                "formatItems": [{"format": 7, "name": "x265", "score": 50}]})],
        );
    }
    s
}

fn posts(st: &Shared) -> usize {
    st.lock()
        .unwrap()
        .seen
        .iter()
        .filter(|(m, _)| m == "POST")
        .count()
}

#[test]
fn copy_is_refused_with_the_flag_off_and_contacts_no_arr() {
    let (disk, nzb) = (disk_with_format_and_profile(), new_state());
    // Real servers are up; with the flag off nothing may reach them.
    serve(disk.clone());
    serve(nzb.clone());
    let r = request_copy(&SyncConfig::Off, CopyOptions::all(), &IndexerSecrets::new());
    assert!(matches!(r, Err(CopyRequestError::SyncOff)));
    assert!(disk.lock().unwrap().seen.is_empty());
    assert!(nzb.lock().unwrap().seen.is_empty());
}

#[test]
fn the_disk_side_is_the_read_only_source_and_nzb_the_target() {
    let cfg = on_config("http://127.0.0.1:9", "http://127.0.0.1:10");
    let SyncConfig::On(settings) = &cfg else {
        panic!("flag on")
    };
    let (source, target) = copy_clients(settings);
    assert!(!source.writes_allowed(), "disk gate must stay closed");
    assert!(target.writes_allowed(), "nzb gate is open for creates");
}

#[test]
fn request_creates_on_nzb_and_only_reads_disk() {
    let (disk, nzb) = (disk_with_format_and_profile(), new_state());
    let cfg = on_config(&serve(disk.clone()), &serve(nzb.clone()));

    let r = request_copy(&cfg, only(true, true, false), &IndexerSecrets::new()).unwrap();
    assert_eq!(r.created(), 2, "{:?}", r.items);

    // The nzb instance now has the format, and the profile scores it by the nzb id.
    let st = nzb.lock().unwrap();
    assert_eq!(st.lists["customformat"][0]["name"], "x265");
    assert_eq!(
        st.lists["qualityprofile"][0]["formatItems"][0]["format"],
        100
    );
    drop(st);

    // The disk instance saw GETs only.
    assert!(
        disk.lock().unwrap().seen.iter().all(|(m, _)| m == "GET"),
        "disk must only be read"
    );
}

#[test]
fn a_second_request_creates_nothing() {
    let (disk, nzb) = (disk_with_format_and_profile(), new_state());
    let cfg = on_config(&serve(disk), &serve(nzb.clone()));
    request_copy(&cfg, only(true, true, false), &IndexerSecrets::new()).unwrap();
    let before = posts(&nzb);

    let r = request_copy(&cfg, only(true, true, false), &IndexerSecrets::new()).unwrap();
    assert_eq!(r.created(), 0);
    assert_eq!(posts(&nzb), before, "no new POST on a repeat request");
}

#[test]
fn masked_indexer_is_listed_until_its_secret_is_supplied() {
    let disk = new_state();
    disk.lock().unwrap().lists.insert(
        "indexer".into(),
        vec![json!({"id": 1, "name": "Geek", "implementation": "Newznab",
            "fields": [{"name": "apiKey", "value": "********"}]})],
    );
    let nzb = new_state();
    let cfg = on_config(&serve(disk), &serve(nzb.clone()));

    let r = request_copy(&cfg, only(false, false, true), &IndexerSecrets::new()).unwrap();
    assert_eq!(r.created(), 0);
    assert_eq!(r.needs_secrets.len(), 1);
    assert_eq!(r.needs_secrets[0].name, "Geek");
    assert_eq!(posts(&nzb), 0, "a masked indexer is never created");

    let mut secrets = IndexerSecrets::new();
    secrets.insert(("geek".into(), "apiKey".into()), "s3cret".into());
    let r = request_copy(&cfg, only(false, false, true), &secrets).unwrap();
    assert_eq!(r.created(), 1);
    assert!(r.needs_secrets.is_empty());
    assert_eq!(
        nzb.lock().unwrap().lists["indexer"][0]["fields"][0]["value"],
        "s3cret"
    );
}

#[test]
fn same_instance_on_both_sides_is_refused_before_any_request() {
    let st = new_state();
    let url = serve(st.clone());
    let cfg = on_config(&url, &url);
    let r = request_copy(&cfg, CopyOptions::all(), &IndexerSecrets::new());
    assert!(matches!(r, Err(CopyRequestError::Arr(_))), "{r:?}");
    assert!(st.lock().unwrap().seen.is_empty());
}
