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
/// A create whose body name is in `reject` fails with an API error.
struct Fake {
    formats: RefCell<Vec<Value>>,
    profiles: RefCell<Vec<Value>>,
    indexers: RefCell<Vec<Value>>,
    naming: RefCell<Value>,
    writes: RefCell<u32>,
    reject: RefCell<Vec<String>>,
}

impl Fake {
    fn new(naming: Value) -> Self {
        Self {
            formats: Default::default(),
            profiles: Default::default(),
            indexers: Default::default(),
            naming: RefCell::new(naming),
            writes: RefCell::new(0),
            reject: Default::default(),
        }
    }
    fn refuse(&self, body: &Value, path: &str) -> Result<(), ArrError> {
        let name = body.get("name").and_then(Value::as_str).unwrap_or("");
        if self.reject.borrow().iter().any(|r| r == name) {
            return Err(ArrError::Api {
                instance: "fake".into(),
                method: "POST".into(),
                path: path.into(),
                status: 400,
                body: "rejected".into(),
            });
        }
        Ok(())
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
        self.refuse(b, "/customformat")?;
        Ok(Self::add(&self.formats, b, &self.writes))
    }
    fn create_quality_profile(&self, b: &Value) -> Result<Written<Value>, ArrError> {
        self.refuse(b, "/qualityprofile")?;
        Ok(Self::add(&self.profiles, b, &self.writes))
    }
    fn create_indexer(&self, b: &Value) -> Result<Written<Value>, ArrError> {
        self.refuse(b, "/indexer")?;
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
        json!({"id": 2, "name": "Masked", "implementation": "Newznab",
            "fields": [{"name": "baseUrl", "value": "https://y"},
                       {"name": "apiKey", "value": "********"}]}),
    ];
    s
}

fn target() -> Fake {
    Fake::new(json!({"id": 1, "renameEpisodes": false,
        "standardEpisodeFormat": "old"}))
}

fn only_indexers() -> CopyOptions {
    CopyOptions {
        indexers: true,
        ..Default::default()
    }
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
    // format + profile HD + indexer NZBgeek + naming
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

#[test]
fn p2_masked_indexer_is_never_created_with_the_mask() {
    let (s, t) = (source(), target());
    let r = copy_settings(&s, &t, only_indexers()).unwrap();
    // Only the unmasked indexer is created; the masked value never reaches the target.
    assert_eq!(r.created(), 1);
    assert!(
        t.indexers
            .borrow()
            .iter()
            .all(|i| !i.to_string().contains("********"))
    );
    // The masked one is listed for hand entry, with field names and no values.
    assert_eq!(
        r.needs_secrets,
        vec![NeedsSecrets {
            name: "Masked".into(),
            implementation: "Newznab".into(),
            fields: vec!["apiKey".into()],
        }]
    );
    assert!(!format!("{r:?}").contains("********"));
}

#[test]
fn p2_supplied_secret_creates_the_masked_indexer() {
    // Fails on c99a89da7db01: that build has no secrets option and never creates
    // an indexer whose secret is masked.
    let (s, t) = (source(), target());
    let mut secrets = IndexerSecrets::new();
    secrets.insert(("masked".into(), "apiKey".into()), "s3cret".into());
    let r = copy_settings_with_secrets(&s, &t, only_indexers(), &secrets).unwrap();
    assert_eq!(r.created(), 2);
    assert!(r.needs_secrets.is_empty());
    let made = t.indexers.borrow().clone();
    let masked = made.iter().find(|i| i["name"] == "Masked").unwrap();
    assert_eq!(masked["fields"][1]["value"], "s3cret");
    // Every other field is copied as it is.
    assert_eq!(masked["fields"][0]["value"], "https://y");
    assert_eq!(masked["implementation"], "Newznab");
    assert_eq!(masked["tags"], json!([]));
}

#[test]
fn p2_write_failure_is_recorded_and_the_run_continues() {
    let (s, t) = (source(), target());
    s.profiles
        .borrow_mut()
        .push(json!({"id": 5, "name": "Other", "formatItems": []}));
    t.reject.borrow_mut().push("HD".into());
    let r = copy_settings(
        &s,
        &t,
        CopyOptions {
            custom_formats: true,
            quality_profiles: true,
            ..Default::default()
        },
    )
    .expect("a write failure must not abort the run");
    let hd = r.items.iter().find(|i| i.name == "HD").unwrap();
    assert!(matches!(&hd.outcome, Outcome::Skipped(m) if m.contains("write failed")));
    let other = r.items.iter().find(|i| i.name == "Other").unwrap();
    assert_eq!(other.outcome, Outcome::Created);
}

#[test]
fn p2_names_match_trimmed_and_case_insensitive() {
    let (s, t) = (source(), target());
    // Target already has the format and profile under different case/whitespace.
    t.formats
        .borrow_mut()
        .push(json!({"id": 50, "name": "X265 "}));
    t.profiles
        .borrow_mut()
        .push(json!({"id": 60, "name": " hd", "formatItems": []}));
    let r = copy_settings(
        &s,
        &t,
        CopyOptions {
            custom_formats: true,
            quality_profiles: true,
            ..Default::default()
        },
    )
    .unwrap();
    assert_eq!(r.created(), 0, "{:?}", r.items);
    assert_eq!(t.formats.borrow().len(), 1);
    assert_eq!(t.profiles.borrow().len(), 1);
}

#[test]
fn p2_duplicate_names_in_source_create_once() {
    let (s, t) = (source(), target());
    s.indexers
        .borrow_mut()
        .push(json!({"id": 9, "name": "nzbgeek", "fields": []}));
    let r = copy_settings(&s, &t, only_indexers()).unwrap();
    assert_eq!(t.indexers.borrow().len(), 1, "NZBgeek once; Masked skipped");
    assert_eq!(r.existing(), 1);
}

#[test]
fn p2_same_instance_is_refused_before_any_request() {
    let (url, seen) = mock(vec![]);
    let a = SonarrV3::new(Instance::new("disk", &url, "k", Side::Disk));
    let b = SonarrV3::new(Instance::new("nzb", format!("{url}/"), "k", Side::Disk));
    assert!(copy_settings(&a, &b, CopyOptions::all()).is_err());
    assert!(seen.lock().unwrap().is_empty());
}

#[test]
fn p2_naming_reports_renamed_keys_and_type_changes() {
    let (body, left_out) = naming_for_target(
        &json!({"id": 1, "renameEpisodes": true, "colonReplacementFormat": 1, "gone": "x"}),
        &json!({"id": 9, "renameEpisodes": "yes", "colonReplacementFormat": "delete"}),
    );
    // A type change keeps the target's value; a key the target lacks is not sent.
    assert_eq!(body["renameEpisodes"], "yes");
    assert_eq!(body["colonReplacementFormat"], "delete");
    assert!(body.get("gone").is_none());
    assert_eq!(body["id"], 9);
    // renameEpisodes and colonReplacementFormat differ in type; "gone" is not on the target.
    assert_eq!(left_out.len(), 3, "{left_out:?}");
}
