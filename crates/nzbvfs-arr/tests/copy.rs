use nzbvfs_arr::*;
use serde_json::{Value, json};
use std::cell::RefCell;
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

/// In-memory arr: lists plus creates with fresh ids; counts creates.
struct Fake {
    formats: RefCell<Vec<Value>>,
    profiles: RefCell<Vec<Value>>,
    indexers: RefCell<Vec<Value>>,
    naming: RefCell<Value>,
    writes: RefCell<u32>,
}

impl Fake {
    fn new(naming: Value) -> Self {
        Self {
            formats: Default::default(),
            profiles: Default::default(),
            indexers: Default::default(),
            naming: RefCell::new(naming),
            writes: RefCell::new(0),
        }
    }
    fn add(list: &RefCell<Vec<Value>>, body: &Value, writes: &RefCell<u32>) -> Written<Value> {
        *writes.borrow_mut() += 1;
        let mut v = body.clone();
        let id = list.borrow().len() as i64 + 100;
        v["id"] = json!(id);
        list.borrow_mut().push(v.clone());
        Written::Applied(v)
    }
}

impl SettingsApi for Fake {
    fn list_custom_formats(&self) -> Result<Vec<Value>, ArrError> {
        Ok(self.formats.borrow().clone())
    }
    fn list_quality_profiles(&self) -> Result<Vec<Value>, ArrError> {
        Ok(self.profiles.borrow().clone())
    }
    fn list_indexers(&self) -> Result<Vec<Value>, ArrError> {
        Ok(self.indexers.borrow().clone())
    }
    fn get_naming(&self) -> Result<Value, ArrError> {
        Ok(self.naming.borrow().clone())
    }
    fn create_custom_format(&self, b: &Value) -> Result<Written<Value>, ArrError> {
        Ok(Self::add(&self.formats, b, &self.writes))
    }
    fn create_quality_profile(&self, b: &Value) -> Result<Written<Value>, ArrError> {
        Ok(Self::add(&self.profiles, b, &self.writes))
    }
    fn create_indexer(&self, b: &Value) -> Result<Written<Value>, ArrError> {
        Ok(Self::add(&self.indexers, b, &self.writes))
    }
    fn put_naming(&self, b: &Value) -> Result<Written<Value>, ArrError> {
        *self.writes.borrow_mut() += 1;
        *self.naming.borrow_mut() = b.clone();
        Ok(Written::Applied(b.clone()))
    }
    fn writes_allowed(&self) -> bool {
        false
    }
}

fn source() -> Fake {
    // v4-shaped source: has a key (`specialsFolderFormat`) the v5 target lacks.
    let s = Fake::new(json!({"id": 1, "renameEpisodes": true,
        "standardEpisodeFormat": "{Series} - S{season:00}E{episode:00}",
        "specialsFolderFormat": "Specials"}));
    *s.formats.borrow_mut() = vec![json!({"id": 7, "name": "x265", "specifications": []})];
    *s.profiles.borrow_mut() = vec![
        json!({"id": 3, "name": "HD", "cutoff": 4, "items": [],
            "formatItems": [{"format": 7, "name": "x265", "score": 50}]}),
        json!({"id": 4, "name": "Orphan", "cutoff": 4, "items": [],
            "formatItems": [{"format": 99, "name": "gone", "score": 10}]}),
    ];
    *s.indexers.borrow_mut() = vec![
        json!({"id": 1, "name": "NZBgeek", "tags": [5], "downloadClientId": 2,
            "fields": [{"name": "baseUrl", "value": "https://x"}, {"name": "apiKey", "value": "abc"}]}),
        json!({"id": 2, "name": "Masked", "fields": [{"name": "apiKey", "value": "********"}]}),
    ];
    s
}

fn target() -> Fake {
    Fake::new(json!({"id": 1, "renameEpisodes": false,
        "standardEpisodeFormat": "old"}))
}

#[test]
fn p2_copy_is_off_unless_requested() {
    let (s, t) = (source(), target());
    let r = copy_settings(&s, &t, CopyOptions::default()).unwrap();
    assert!(r.items.is_empty());
    assert_eq!(*t.writes.borrow(), 0);
}

#[test]
fn p2_copies_remaps_and_reports_what_it_could_not() {
    let (s, t) = (source(), target());
    let r = copy_settings(&s, &t, CopyOptions::all()).unwrap();
    // format + profile HD + indexer + naming
    assert_eq!(r.created(), 4);
    let skipped: Vec<_> = r.skipped().iter().map(|i| i.name.clone()).collect();
    assert!(skipped.contains(&"Orphan".to_string()), "{skipped:?}");
    assert!(skipped.contains(&"Masked".to_string()));
    assert!(skipped.contains(&"naming (version difference)".to_string()));
    // Profile score re-pointed to the target's new format id (100).
    let hd = t.profiles.borrow()[0].clone();
    assert_eq!(hd["formatItems"][0]["format"], 100);
    assert_eq!(hd["formatItems"][0]["score"], 50);
    // Indexer lost the source's tag and download client ids.
    let ix = t.indexers.borrow()[0].clone();
    assert_eq!(ix["tags"], json!([]));
    assert_eq!(ix["downloadClientId"], 0);
    // Naming took the source values on the target's id; extra v4 key not sent.
    let n = t.naming.borrow().clone();
    assert_eq!(n["renameEpisodes"], true);
    assert_eq!(n["id"], 1);
    assert!(n.get("specialsFolderFormat").is_none());
}

#[test]
fn p2_second_run_creates_nothing() {
    let (s, t) = (source(), target());
    copy_settings(&s, &t, CopyOptions::all()).unwrap();
    let writes = *t.writes.borrow();
    let r = copy_settings(&s, &t, CopyOptions::all()).unwrap();
    assert_eq!(r.created(), 0);
    assert_eq!(*t.writes.borrow(), writes);
    assert_eq!(t.formats.borrow().len(), 1);
    assert_eq!(t.profiles.borrow().len(), 1);
    assert_eq!(t.indexers.borrow().len(), 1);
}

#[test]
fn p2_never_writes_to_the_source_instance() {
    // Real SonarrV3 as the source behind a closed disk gate, over a socket.
    let (url, seen) = mock(vec![
        ("GET /api/v3/customformat", 200, "[]".into()),
        ("GET /api/v3/qualityprofile", 200, "[]".into()),
        ("GET /api/v3/indexer", 200, "[]".into()),
        ("GET /api/v3/config/naming", 200, r#"{"id":1}"#.into()),
    ]);
    let src = SonarrV3::new(Instance::new("disk", &url, "k", Side::Disk));
    let t = target();
    copy_settings(&src, &t, CopyOptions::all()).unwrap();
    assert!(seen.lock().unwrap().iter().all(|(m, _)| m == "GET"));
    assert_eq!(src.skipped_writes(), 0);
    // A source whose gate was opened is refused outright.
    let open = SonarrV3::new(Instance::new("disk", &url, "k", Side::Disk)).with_allow_writes(true);
    assert!(copy_settings(&open, &t, CopyOptions::all()).is_err());
}

#[test]
fn p2_closed_target_gate_is_reported_not_faked() {
    let (url, seen) = mock(vec![("GET /api/v3/customformat", 200, "[]".into())]);
    let tgt = SonarrV3::new(Instance::new("nzb", &url, "k", Side::Disk)); // gate closed
    let s = source();
    let r = copy_settings(
        &s,
        &tgt,
        CopyOptions {
            custom_formats: true,
            ..Default::default()
        },
    )
    .unwrap();
    assert_eq!(r.created(), 0);
    assert_eq!(r.skipped().len(), 1);
    assert!(seen.lock().unwrap().iter().all(|(m, _)| m == "GET"));
}
