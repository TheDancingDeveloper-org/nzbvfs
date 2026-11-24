//! T7: swap an unplayable episode to disk, and fail back (WI-4540, S5).
//!
//! Port of `tools/arr-sync/tests/test_swap.py` and `test_fallback.py`. Both
//! Sonarr instances are mock servers on real sockets, so "no request reaches
//! the disk instance" is asserted on what the server saw.
//!
//! The world is one Severance episode: on sonarr-nzb it is unplayable, and
//! sonarr-disk does not have the series yet. Each cycle builds a fresh
//! `SwapCycle` over the same catalogue, so every cycle is a restart.

use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpListener;
use std::sync::atomic::{AtomicBool, AtomicI64, Ordering};
use std::sync::{Arc, Mutex};

use nzbvfs_arr::{Instance, Side, SonarrV3};
use nzbvfs_catalog::{Catalog, SwapState};
use nzbvfs_sync::{
    DIR_FAIL_BACK, DIR_TO_DISK, HealthError, HealthSource, LOCK_SECS, Metrics, REGRAB_WINDOW_SECS,
    Snapshot, SwapCycle, SwapError, SwapSettings, SyncConfig, SyncSettings,
};
use serde_json::{Value, json};

const T0: i64 = 1_800_000_000;
const HOUR: i64 = 3600;
const SEV_PATH: &str = "/mnt/nzbvfs/tv/Severance/Season 01/Severance - S01E01.mkv";
const NEW_PATH: &str = "/mnt/nzbvfs/tv/Severance/Season 01/Severance - S01E01 (2).mkv";
const SEV_KEY: &str = "tvdb:371980";
const NZB_SERIES: i64 = 1;
const NZB_EPISODE: i64 = 501;
const EPISODE_2: i64 = 502;
const BAD_FILE: i64 = 311;
const GRAB: i64 = 9001;

// ---- time -------------------------------------------------------------------

fn iso(secs: i64) -> String {
    let days = secs.div_euclid(86_400);
    let rem = secs.rem_euclid(86_400);
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let y = yoe + era * 400 + i64::from(m <= 2);
    format!(
        "{y:04}-{m:02}-{d:02}T{:02}:{:02}:{:02}Z",
        rem / 3600,
        rem % 3600 / 60,
        rem % 60
    )
}

// ---- the mock Sonarr ---------------------------------------------------------

#[derive(Default)]
struct State {
    series: Vec<Value>,
    episodes: Vec<Value>,
    files: Vec<Value>,
    history: Vec<Value>,
    lookup: Vec<Value>,
    episodes_on_add: Vec<Value>,
    next_id: i64,
    /// Answer every request with this status.
    fail_status: Option<u16>,
    /// Apply the next matching write, then answer 500: the crash between a
    /// write and its record. Matches `"METHOD /path"` by prefix.
    fail_after: Option<String>,
}

struct Mock {
    url: String,
    state: Arc<Mutex<State>>,
    seen: Arc<Mutex<Vec<(String, String)>>>,
}

impl Mock {
    fn start(state: State) -> Self {
        let state = Arc::new(Mutex::new(state));
        let seen: Arc<Mutex<Vec<(String, String)>>> = Arc::default();
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let (st, log) = (state.clone(), seen.clone());
        std::thread::spawn(move || {
            for stream in listener.incoming() {
                let Ok(mut s) = stream else { break };
                let mut r = BufReader::new(s.try_clone().unwrap());
                let mut line = String::new();
                if r.read_line(&mut line).unwrap_or(0) == 0 {
                    continue;
                }
                let mut p = line.split_whitespace();
                let method = p.next().unwrap().to_string();
                let target = p.next().unwrap().to_string();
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
                log.lock().unwrap().push((method.clone(), target.clone()));
                let (path, query) = target.split_once('?').unwrap_or((&target, ""));
                let path = path.trim_start_matches("/api/v3");
                let body: Value = serde_json::from_slice(&body).unwrap_or(Value::Null);
                let (status, out) = handle(&mut st.lock().unwrap(), &method, path, query, &body);
                let _ = write!(
                    s,
                    "HTTP/1.1 {status} X\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{out}",
                    out.len()
                );
            }
        });
        Mock { url, state, seen }
    }

    fn instance(&self, name: &str, side: Side, writes: bool) -> Box<SonarrV3> {
        let i = Instance::new(name, &self.url, "key", side);
        let v3 = SonarrV3::new(i);
        Box::new(if side == Side::Disk {
            v3.with_allow_writes(writes)
        } else {
            v3
        })
    }

    fn requests(&self) -> Vec<(String, String)> {
        self.seen.lock().unwrap().clone()
    }

    fn writes(&self, method: &str, suffix: &str) -> Vec<(String, String)> {
        self.requests()
            .into_iter()
            .filter(|(m, t)| m == method && t.split('?').next().unwrap().ends_with(suffix))
            .collect()
    }

    fn all_writes(&self) -> Vec<(String, String)> {
        self.requests()
            .into_iter()
            .filter(|(m, _)| m != "GET")
            .collect()
    }

    fn with<R>(&self, f: impl FnOnce(&mut State) -> R) -> R {
        f(&mut self.state.lock().unwrap())
    }
}

fn qs(query: &str, key: &str) -> Option<i64> {
    query
        .split('&')
        .find_map(|p| p.strip_prefix(&format!("{key}=")))
        .and_then(|v| v.parse().ok())
}

fn num(v: &Value, k: &str) -> i64 {
    v.get(k).and_then(Value::as_i64).unwrap_or(0)
}

fn handle(st: &mut State, method: &str, path: &str, query: &str, body: &Value) -> (u16, String) {
    if let Some(code) = st.fail_status {
        return (code, "{\"error\":\"boom\"}".into());
    }
    let pending = st
        .fail_after
        .as_ref()
        .is_some_and(|p| format!("{method} {path}").starts_with(p.as_str()));
    let (status, out) = route(st, method, path, query, body);
    if pending && status < 300 {
        st.fail_after = None;
        return (500, "{\"error\":\"crashed after the write\"}".into());
    }
    (status, out)
}

fn route(st: &mut State, method: &str, path: &str, query: &str, body: &Value) -> (u16, String) {
    let ok = |v: Value| (200, v.to_string());
    match (method, path) {
        ("GET", "/series") => ok(json!(st.series)),
        ("GET", "/tag") => ok(json!([])),
        ("GET", "/series/lookup") => ok(json!(st.lookup)),
        ("GET", "/rootfolder") => ok(json!([{"id": 1, "path": "/tv"}])),
        ("GET", "/qualityprofile") => ok(json!([{"id": 4, "name": "HD-1080p"}])),
        ("GET", "/episode") => {
            let id = qs(query, "seriesId").unwrap_or(0);
            ok(json!(
                st.episodes
                    .iter()
                    .filter(|e| num(e, "seriesId") == id)
                    .collect::<Vec<_>>()
            ))
        }
        ("GET", "/episodefile") => {
            let id = qs(query, "seriesId").unwrap_or(0);
            ok(json!(
                st.files
                    .iter()
                    .filter(|f| num(f, "seriesId") == id)
                    .collect::<Vec<_>>()
            ))
        }
        ("GET", "/history") => {
            let id = qs(query, "episodeId").unwrap_or(0);
            let mut records: Vec<&Value> = st
                .history
                .iter()
                .filter(|h| num(h, "episodeId") == id)
                .collect();
            records.reverse();
            ok(json!({"records": records}))
        }
        ("POST", "/series") => {
            st.next_id += 1;
            let id = 9 + st.next_id - 1;
            let mut series = body.clone();
            series["id"] = json!(id);
            st.series.push(series.clone());
            for e in st.episodes_on_add.clone() {
                st.next_id += 1;
                let mut e = e;
                e["id"] = json!(900 + st.next_id);
                e["seriesId"] = json!(id);
                st.episodes.push(e);
            }
            ok(series)
        }
        ("POST", "/command") => ok(json!({"id": 1, "name": body["name"]})),
        ("POST", p) if p.starts_with("/history/failed/") => {
            let grab = p.rsplit('/').next().unwrap().parse::<i64>().unwrap_or(0);
            let episode = st
                .history
                .iter()
                .find(|h| num(h, "id") == grab)
                .map_or(0, |h| num(h, "episodeId"));
            let id = 8000 + st.history.len() as i64;
            st.history.push(json!({
                "id": id, "episodeId": episode, "eventType": "downloadFailed",
                "date": iso(now_hint())
            }));
            (200, "{}".into())
        }
        ("PUT", p) if p.starts_with("/episode/") => {
            let id = p.rsplit('/').next().unwrap().parse::<i64>().unwrap_or(0);
            match st.episodes.iter_mut().find(|e| num(e, "id") == id) {
                Some(e) => {
                    e["monitored"] = body["monitored"].clone();
                    ok(e.clone())
                }
                None => (404, "{}".into()),
            }
        }
        ("DELETE", p) if p.starts_with("/episodefile/") => {
            let id = p.rsplit('/').next().unwrap().parse::<i64>().unwrap_or(0);
            st.files.retain(|f| num(f, "id") != id);
            for e in st
                .episodes
                .iter_mut()
                .filter(|e| num(e, "episodeFileId") == id)
            {
                e["hasFile"] = json!(false);
                e["episodeFileId"] = json!(0);
            }
            (200, "{}".into())
        }
        _ => (404, "{}".into()),
    }
}

/// The clock the mock stamps new history with; the test sets it.
static NOW: AtomicI64 = AtomicI64::new(T0);
fn now_hint() -> i64 {
    NOW.load(Ordering::Relaxed)
}

// ---- the world ---------------------------------------------------------------

struct StubHealth(Arc<Mutex<Result<Snapshot, HealthError>>>);
impl HealthSource for StubHealth {
    fn snapshot(&self) -> Result<Snapshot, HealthError> {
        self.0.lock().unwrap().clone()
    }
}

fn member(path: &str, state: &str, confirmed: bool, checked: i64, beyond_repair: bool) -> Value {
    json!({"path": path, "state": state, "confirmed": confirmed,
           "checked_at": iso(checked), "beyond_repair": beyond_repair,
           "release": "Severance.S01E01.1080p-GRP"})
}

fn snapshot(tripped: bool, members: Vec<Value>) -> Snapshot {
    Snapshot::from_json(&json!({"tripped": tripped, "members": members})).unwrap()
}

fn unplayable() -> Value {
    member(SEV_PATH, "unplayable", true, T0, false)
}

fn episode(id: i64, series: i64, season: u32, number: u32, file: i64, monitored: bool) -> Value {
    json!({"id": id, "seriesId": series, "tvdbId": 371980, "seasonNumber": season,
           "episodeNumber": number, "episodeFileId": file, "hasFile": file != 0,
           "monitored": monitored})
}

struct World {
    disk: Mock,
    nzb: Mock,
    health: Arc<Mutex<Result<Snapshot, HealthError>>>,
    catalog: Catalog,
    clock: Arc<AtomicI64>,
    enabled: Arc<AtomicBool>,
    metrics: Arc<Metrics>,
    max_per_day: u32,
}

#[derive(Clone, Copy)]
struct Opts {
    apply: bool,
    disk_writes: bool,
}
const FULL: Opts = Opts {
    apply: true,
    disk_writes: true,
};

fn world(disk_has_series: bool, members: Vec<Value>, tripped: bool) -> World {
    let mut disk_series =
        vec![json!({"id": 5, "tvdbId": 81189, "title": "Other", "path": "/tv/Other"})];
    let mut disk_episodes = vec![];
    if disk_has_series {
        disk_series.push(
            json!({"id": 9, "tvdbId": 371980, "title": "Severance", "path": "/tv/Severance"}),
        );
        disk_episodes = vec![
            episode(901, 9, 1, 1, 0, false),
            episode(902, 9, 1, 2, 0, false),
        ];
    }
    let severance = json!({"id": 0, "tvdbId": 371980, "title": "Severance", "path": ""});
    let disk = Mock::start(State {
        series: disk_series,
        episodes: disk_episodes,
        lookup: vec![severance],
        episodes_on_add: vec![episode(0, 0, 1, 1, 0, false), episode(0, 0, 1, 2, 0, false)],
        ..State::default()
    });
    let nzb = Mock::start(State {
        series: vec![
            json!({"id": NZB_SERIES, "tvdbId": 371980, "title": "Severance",
                            "path": "/mnt/nzbvfs/tv/Severance", "monitored": true}),
        ],
        episodes: vec![
            episode(NZB_EPISODE, NZB_SERIES, 1, 1, BAD_FILE, true),
            episode(EPISODE_2, NZB_SERIES, 1, 2, 0, true),
        ],
        files: vec![
            json!({"id": BAD_FILE, "seriesId": NZB_SERIES, "seasonNumber": 1, "path": SEV_PATH}),
        ],
        history: vec![
            json!({"id": GRAB, "episodeId": NZB_EPISODE, "eventType": "grabbed",
                             "date": iso(T0 - 4 * HOUR)}),
        ],
        ..State::default()
    });
    let catalog = Catalog::open_in_memory().unwrap();
    catalog.enable_sync_schema().unwrap();
    NOW.store(T0, Ordering::Relaxed);
    World {
        disk,
        nzb,
        health: Arc::new(Mutex::new(Ok(snapshot(tripped, members)))),
        catalog,
        clock: Arc::new(AtomicI64::new(T0)),
        enabled: Arc::new(AtomicBool::new(true)),
        metrics: Arc::new(Metrics::new()),
        max_per_day: 20,
    }
}

impl World {
    fn set_time(&self, t: i64) {
        self.clock.store(t, Ordering::Relaxed);
        NOW.store(t, Ordering::Relaxed);
    }

    fn cycle(&self, o: Opts) -> SwapCycle {
        let enabled = self.enabled.clone();
        let clock = self.clock.clone();
        SwapCycle {
            disk: self
                .disk
                .instance("sonarr-disk", Side::Disk, o.apply && o.disk_writes),
            nzb: self.nzb.instance("sonarr-nzb", Side::Nzb, true),
            health: Box::new(StubHealth(self.health.clone())),
            catalog: self.catalog.clone(),
            metrics: self.metrics.clone(),
            settings: SwapSettings {
                apply: o.apply,
                allow_disk_writes: o.disk_writes,
                max_swaps_per_day: self.max_per_day,
                ..SwapSettings::default()
            },
            enabled: Box::new(move || enabled.load(Ordering::Relaxed)),
            now: Box::new(move || clock.load(Ordering::Relaxed)),
        }
    }

    fn run(&self, o: Opts) -> Result<nzbvfs_sync::SwapResult, SwapError> {
        self.cycle(o).run_cycle()
    }

    fn row(&self, number: u32) -> Option<nzbvfs_catalog::SwapRecord> {
        self.catalog.swap(SEV_KEY, 1, number).unwrap()
    }

    fn outcome(&self, number: u32) -> Option<String> {
        let ctx = self.catalog.swap_ctx(SEV_KEY, 1, number).unwrap();
        serde_json::from_str::<Value>(&ctx).unwrap()["outcome"]
            .as_str()
            .map(str::to_string)
    }

    fn import_on_disk(&self) {
        self.disk.with(|s| {
            for e in s.episodes.iter_mut() {
                if e["seasonNumber"] == 1 && e["episodeNumber"] == 1 && e["monitored"] == true {
                    e["hasFile"] = json!(true);
                    e["episodeFileId"] = json!(999);
                }
            }
        });
    }

    /// Hourly cycles, each a restart. An error is swallowed and the next
    /// cycle resumes. The disk file is imported two hours after the first
    /// disk search is seen.
    fn drive(&self, hours: i64) {
        let mut first_search = None;
        for hour in 0..=hours {
            self.set_time(T0 + hour * HOUR);
            if first_search.is_none() && !self.disk.writes("POST", "/command").is_empty() {
                first_search = Some(hour);
            }
            if first_search.is_some_and(|h| hour >= h + 2) {
                self.import_on_disk();
            }
            let _ = self.run(FULL);
        }
    }

    fn assert_settled(&self, series_added: usize) {
        assert_eq!(self.disk.writes("POST", "/series").len(), series_added);
        let failed = self.nzb.with(|s| {
            s.history
                .iter()
                .filter(|h| h["eventType"] == "downloadFailed")
                .count()
        });
        assert_eq!(failed, 1, "the grab is marked failed once");
        assert!(
            self.nzb
                .with(|s| s.files.iter().all(|f| num(f, "id") != BAD_FILE))
        );
        assert!(self.disk.with(|s| {
            s.episodes
                .iter()
                .any(|e| e["episodeNumber"] == 1 && e["monitored"] == true)
        }));
        assert!(self.nzb.with(|s| {
            s.episodes
                .iter()
                .any(|e| num(e, "id") == NZB_EPISODE && e["monitored"] == false)
        }));
        let row = self.row(1).unwrap();
        assert_eq!(row.state, SwapState::Done);
        assert_eq!(self.outcome(1).as_deref(), Some("swapped"));
    }
}

// ---- T13: the swap, from re-grab to disk ----------------------------------------

#[test]
fn usenet_to_disk_completes_with_a_restart_every_cycle() {
    let w = world(false, vec![unplayable()], false);
    w.drive(120);
    w.assert_settled(1);
    assert!(
        w.catalog
            .episode_locked(SEV_KEY, 1, 1, T0 + 100 * HOUR)
            .unwrap()
    );
    assert!(
        !w.catalog
            .episode_locked(SEV_KEY, 1, 1, T0 + 100 * HOUR + LOCK_SECS)
            .unwrap()
    );
}

#[test]
fn re_grab_is_marked_failed_then_waits_for_the_window() {
    let w = world(false, vec![unplayable()], false);
    let r = w.run(FULL).unwrap();
    assert_eq!(r.started, 1);
    assert_eq!(
        w.nzb
            .writes("POST", &format!("/history/failed/{GRAB}"))
            .len(),
        1
    );
    let row = w.row(1).unwrap();
    assert_eq!(row.step, "regrab");
    assert_eq!(row.state, SwapState::Active);
    assert_eq!(row.direction, DIR_TO_DISK);
    assert!(
        w.disk.requests().is_empty(),
        "nothing reaches disk before the window ends"
    );
}

/// A write that lands and then reports an error is the crash between a write
/// and its record. The next cycle repeats the step and must not write twice.
#[test]
fn restart_after_each_write_is_safe() {
    for (host, pattern) in [
        ("nzb", "POST /history/failed"),
        ("disk", "POST /series"),
        ("disk", "PUT /episode"),
        ("nzb", "PUT /episode"),
        ("disk", "POST /command"),
        ("nzb", "DELETE /episodefile"),
    ] {
        let w = world(false, vec![unplayable()], false);
        let mock = if host == "disk" { &w.disk } else { &w.nzb };
        mock.with(|s| s.fail_after = Some(pattern.to_string()));
        w.drive(120);
        assert!(
            mock.with(|s| s.fail_after.is_none()),
            "{pattern}: the crash happened"
        );
        w.assert_settled(1);
        assert_eq!(
            w.disk.writes("PUT", "").len(),
            1,
            "{pattern}: disk monitored once"
        );
    }
}

#[test]
fn no_replacement_moves_to_disk_and_keeps_the_nzb_entry_until_import() {
    let w = world(false, vec![unplayable()], false);
    w.run(FULL).unwrap();
    w.set_time(T0 + REGRAB_WINDOW_SECS + 60);
    w.run(FULL).unwrap();

    let added: Vec<Value> = w.disk.with(|s| {
        s.series
            .iter()
            .filter(|x| x["tvdbId"] == 371980)
            .cloned()
            .collect()
    });
    assert_eq!(added.len(), 1);
    assert_eq!(added[0]["title"], "Severance");
    assert_eq!(added[0]["monitored"], false, "added unmonitored");
    assert_eq!(w.disk.writes("POST", "/series").len(), 1);
    assert_eq!(w.disk.writes("POST", "/command").len(), 1);
    assert!(w.nzb.with(|s| {
        s.episodes
            .iter()
            .any(|e| num(e, "id") == NZB_EPISODE && e["monitored"] == false && e["hasFile"] == true)
    }));
    assert!(
        w.nzb
            .with(|s| s.files.iter().any(|f| num(f, "id") == BAD_FILE))
    );
    assert_eq!(w.row(1).unwrap().step, "disk_search");
    assert_eq!(
        w.catalog
            .swap_starts_today(DIR_TO_DISK, w.clock.load(Ordering::Relaxed))
            .unwrap(),
        1
    );
}

#[test]
fn disk_writes_off_regrabs_then_touches_no_disk() {
    let off = Opts {
        apply: true,
        disk_writes: false,
    };
    let w = world(false, vec![unplayable()], false);
    w.run(off).unwrap();
    w.set_time(T0 + REGRAB_WINDOW_SECS + 60);
    for _ in 0..3 {
        w.run(off).unwrap();
    }
    assert_eq!(
        w.nzb
            .writes("POST", &format!("/history/failed/{GRAB}"))
            .len(),
        1
    );
    assert!(
        w.disk.requests().is_empty(),
        "no request of any kind reaches the disk instance"
    );
    assert!(w.nzb.with(|s| {
        s.episodes
            .iter()
            .any(|e| num(e, "id") == NZB_EPISODE && e["monitored"] == true)
    }));
    assert!(
        w.nzb
            .with(|s| s.files.iter().any(|f| num(f, "id") == BAD_FILE))
    );
    let row = w.row(1).unwrap();
    assert_eq!(
        (row.state, row.step.as_str()),
        (SwapState::Active, "regrab")
    );
    assert_eq!(
        w.catalog
            .swap_starts_today(DIR_TO_DISK, T0 + REGRAB_WINDOW_SECS + 60)
            .unwrap(),
        0
    );

    // Turning disk writes on lets the waiting swap continue from where it is.
    w.run(FULL).unwrap();
    assert_eq!(w.row(1).unwrap().step, "disk_search");
    assert_eq!(
        w.nzb
            .writes("POST", &format!("/history/failed/{GRAB}"))
            .len(),
        1,
        "no second re-grab"
    );
}

#[test]
fn a_closed_disk_gate_skips_the_write_even_if_the_cycle_asks() {
    // The ladder says disk writes are on but the client's own gate (S1) is
    // closed: the write never leaves the process and the step fails.
    let w = world(true, vec![unplayable()], false);
    w.run(FULL).unwrap();
    w.set_time(T0 + REGRAB_WINDOW_SECS + 60);
    let mut cycle = w.cycle(FULL);
    cycle.disk = w.disk.instance("sonarr-disk", Side::Disk, false);
    let err = cycle.run_cycle().unwrap_err();
    assert!(err.to_string().contains("gate is closed"), "{err}");
    assert!(w.disk.all_writes().is_empty());
}

#[test]
fn disk_series_already_present_is_used_not_added() {
    let w = world(true, vec![unplayable()], false);
    w.drive(120);
    w.assert_settled(0);
}

// ---- healing -----------------------------------------------------------------------

fn replace_file(w: &World) {
    w.nzb.with(|s| {
        s.files
            .push(json!({"id": 312, "seriesId": NZB_SERIES, "seasonNumber": 1, "path": NEW_PATH}));
        for e in s
            .episodes
            .iter_mut()
            .filter(|e| num(e, "id") == NZB_EPISODE)
        {
            e["episodeFileId"] = json!(312);
        }
    });
}

#[test]
fn healthy_replacement_heals_without_touching_disk() {
    let w = world(false, vec![unplayable()], false);
    w.run(FULL).unwrap();
    replace_file(&w);
    *w.health.lock().unwrap() = Ok(snapshot(
        false,
        vec![
            unplayable(),
            member(NEW_PATH, "healthy", false, T0 + 2 * HOUR, false),
        ],
    ));
    w.set_time(T0 + 3 * HOUR);
    let r = w.run(FULL).unwrap();
    assert_eq!(r.healed, 1);
    let row = w.row(1).unwrap();
    assert_eq!(row.state, SwapState::Done);
    assert_eq!(w.outcome(1).as_deref(), Some("healed"));
    assert!(w.disk.requests().is_empty());
    assert!(
        !w.catalog
            .episode_locked(SEV_KEY, 1, 1, T0 + 3 * HOUR)
            .unwrap()
    );
}

#[test]
fn replacement_audited_before_the_re_grab_does_not_heal() {
    let w = world(false, vec![unplayable()], false);
    w.run(FULL).unwrap();
    replace_file(&w);
    *w.health.lock().unwrap() = Ok(snapshot(
        false,
        vec![member(NEW_PATH, "healthy", false, T0 - HOUR, false)],
    ));
    w.set_time(T0 + 3 * HOUR);
    w.run(FULL).unwrap();
    let row = w.row(1).unwrap();
    assert_eq!(
        (row.state, row.step.as_str()),
        (SwapState::Active, "regrab")
    );
}

// ---- guards --------------------------------------------------------------------------

#[test]
fn thirty_day_lock_stops_a_new_swap_for_the_episode() {
    let w = world(false, vec![unplayable()], false);
    w.catalog
        .lock_episode(SEV_KEY, 1, 1, T0 + LOCK_SECS)
        .unwrap();
    let r = w.run(FULL).unwrap();
    assert_eq!(r.started, 0);
    assert!(w.nzb.all_writes().is_empty());
}

#[test]
fn daily_cap_defers_the_disk_move_but_not_the_re_grab() {
    let mut w = world(false, vec![unplayable()], false);
    w.max_per_day = 0;
    w.run(FULL).unwrap();
    assert_eq!(
        w.nzb
            .writes("POST", &format!("/history/failed/{GRAB}"))
            .len(),
        1
    );
    w.set_time(T0 + REGRAB_WINDOW_SECS + 60);
    w.run(FULL).unwrap();
    assert!(w.disk.requests().is_empty());
    assert_eq!(w.row(1).unwrap().step, "regrab");

    // The cap counts per UTC day: a raised cap lets the same swap go on.
    w.max_per_day = 1;
    w.run(FULL).unwrap();
    assert_eq!(w.row(1).unwrap().step, "disk_search");
    assert_eq!(
        w.catalog
            .swap_starts_today(DIR_TO_DISK, w.clock.load(Ordering::Relaxed))
            .unwrap(),
        1
    );
}

#[test]
fn tripped_breaker_acts_on_nothing() {
    let w = world(false, vec![unplayable()], true);
    let r = w.run(FULL).unwrap();
    assert!(r.tripped);
    assert!(w.disk.requests().is_empty() && w.nzb.requests().is_empty());
    assert!(w.catalog.active_swaps().unwrap().is_empty());
}

#[test]
fn health_with_no_clear_answer_acts_on_nothing() {
    let w = world(false, vec![unplayable()], false);
    *w.health.lock().unwrap() = Err(HealthError("catalogue unreadable".into()));
    let err = w.run(FULL).unwrap_err();
    assert!(matches!(err, SwapError::Health(_)));
    assert!(w.disk.requests().is_empty() && w.nzb.requests().is_empty());
    assert!(w.catalog.active_swaps().unwrap().is_empty());
}

#[test]
fn malformed_health_documents_fail_closed() {
    for payload in [
        json!([]),
        json!({"members": []}),
        json!({"tripped": "no", "members": []}),
        json!({"tripped": false}),
        json!({"tripped": false, "members": [{"path": "relative.mkv", "state": "healthy"}]}),
        json!({"tripped": false, "members": [{"path": "/a.mkv", "state": 3}]}),
        json!({"tripped": false, "members": [{"path": "/a.mkv", "state": "unplayable", "confirmed": "yes"}]}),
    ] {
        assert!(Snapshot::from_json(&payload).is_err(), "{payload}");
    }
    let ok = Snapshot::from_json(&json!({"tripped": false, "members": [
        {"path": "/a", "state": "unplayable", "confirmed": true, "release": "R"},
        {"path": "/b", "state": "unplayable", "confirmed": false},
        {"path": "/c", "state": "unrecoverable"},
        {"path": "/d", "state": "degraded", "beyond_repair": true},
        {"path": "/e", "state": "degraded"},
    ]}))
    .unwrap();
    let paths = |v: Vec<&nzbvfs_sync::Member>| v.iter().map(|m| m.path.clone()).collect::<Vec<_>>();
    assert_eq!(paths(ok.confirmed_unplayable()), ["/a"]);
    assert_eq!(paths(ok.unrecoverable_members()), ["/c", "/d"]);
    assert_eq!(ok.get("/a").unwrap().release.as_deref(), Some("R"));
}

#[test]
fn dry_run_writes_nothing_and_records_no_swap() {
    let dry = Opts {
        apply: false,
        disk_writes: true,
    };
    let w = world(false, vec![unplayable()], false);
    w.run(dry).unwrap();
    w.set_time(T0 + REGRAB_WINDOW_SECS + 60);
    w.run(dry).unwrap();
    assert!(w.disk.requests().is_empty());
    assert!(w.nzb.all_writes().is_empty());
    assert!(w.catalog.active_swaps().unwrap().is_empty());
}

#[test]
fn an_arr_error_stops_the_cycle_and_is_recorded() {
    let w = world(false, vec![unplayable()], false);
    w.run(FULL).unwrap();
    w.set_time(T0 + REGRAB_WINDOW_SECS + 60);
    w.disk.with(|s| s.fail_status = Some(500));
    let err = w.run(FULL).unwrap_err();
    assert!(err.to_string().contains("500"), "{err}");

    let row = w.row(1).unwrap();
    // The window step is recorded; the failing disk step is not, and it is
    // named as the attempt so a restart knows where it was.
    assert_eq!(row.step, "regrab_wait");
    assert!(row.last_error.as_deref().unwrap().contains("500"));
    let ctx = w.catalog.swap_ctx(SEV_KEY, 1, 1).unwrap();
    assert!(ctx.contains("\"attempt\":\"disk_series\""), "{ctx}");
    assert!(w.disk.writes("POST", "/command").is_empty());

    w.disk.with(|s| s.fail_status = None);
    w.run(FULL).unwrap();
    assert_eq!(w.row(1).unwrap().step, "disk_search");
}

#[test]
fn turning_the_flag_off_mid_swap_stops_cleanly_and_resumes_without_a_repeat() {
    let w = world(false, vec![unplayable()], false);
    w.run(FULL).unwrap();
    w.set_time(T0 + REGRAB_WINDOW_SECS + 60);

    // Off before the cycle: nothing is read or written.
    w.enabled.store(false, Ordering::Relaxed);
    let (d, n) = (w.disk.requests().len(), w.nzb.requests().len());
    let r = w.run(FULL).unwrap();
    assert!(r.disabled);
    assert_eq!((w.disk.requests().len(), w.nzb.requests().len()), (d, n));

    // Off after some steps: the flag is read before every step, so the swap
    // stops at its recorded step. Count the reads to flip it after two.
    w.enabled.store(true, Ordering::Relaxed);
    let reads = Arc::new(AtomicI64::new(0));
    let mut cycle = w.cycle(FULL);
    let (flag, seen) = (w.enabled.clone(), reads.clone());
    cycle.enabled = Box::new(move || {
        // cycle gate, then one read per step: allow the gate and two steps.
        seen.fetch_add(1, Ordering::Relaxed) < 3 && flag.load(Ordering::Relaxed)
    });
    cycle.run_cycle().unwrap();
    let row = w.row(1).unwrap();
    assert_eq!(row.state, SwapState::Active);
    assert_eq!(
        row.step, "disk_series",
        "stopped after two steps, at the recorded step"
    );
    assert!(
        w.disk.writes("POST", "/command").is_empty(),
        "no write after the flag went off"
    );
    let writes_before = (w.disk.all_writes().len(), w.nzb.all_writes().len());

    // On again: resumes after the recorded step; nothing is repeated.
    w.run(FULL).unwrap();
    assert_eq!(w.row(1).unwrap().step, "disk_search");
    assert_eq!(w.disk.writes("POST", "/series").len(), 1);
    assert_eq!(w.disk.writes("POST", "/command").len(), 1);
    assert_eq!(
        w.nzb
            .writes("POST", &format!("/history/failed/{GRAB}"))
            .len(),
        1
    );
    assert!(w.disk.all_writes().len() > writes_before.0 - 1);
}

// ---- fail back (WI-4508) ---------------------------------------------------------------

fn history(w: &World, records: Vec<Value>) {
    w.nzb.with(|s| s.history.extend(records));
}

fn failed(id: i64, hours_ago: i64) -> Value {
    json!({"id": id, "episodeId": EPISODE_2, "eventType": "downloadFailed", "date": iso(T0 - hours_ago * HOUR)})
}

fn grabbed(id: i64, hours_ago: i64) -> Value {
    json!({"id": id, "episodeId": EPISODE_2, "eventType": "grabbed",
           "date": iso(T0 - hours_ago * HOUR), "sourceTitle": "Severance.S01E02.1080p-GRP"})
}

fn assert_failed_back(w: &World, number: u32, nzb_episode: i64, reason: &str) {
    assert!(w.disk.with(|s| {
        s.episodes
            .iter()
            .any(|e| e["episodeNumber"] == number && e["monitored"] == true)
    }));
    assert!(w.nzb.with(|s| {
        s.episodes
            .iter()
            .any(|e| num(e, "id") == nzb_episode && e["monitored"] == false)
    }));
    assert_eq!(w.disk.writes("POST", "/command").len(), 1);
    let row = w.row(number).unwrap();
    assert_eq!(row.state, SwapState::Done);
    assert_eq!(row.direction, DIR_FAIL_BACK);
    assert_eq!(w.outcome(number).as_deref(), Some("failed_back"));
    let ctx = w.catalog.swap_ctx(SEV_KEY, 1, number).unwrap();
    assert!(ctx.contains(&format!("\"reason\":\"{reason}\"")), "{ctx}");
}

#[test]
fn two_failed_grabs_fail_the_episode_back() {
    let w = world(false, vec![], false);
    history(&w, vec![failed(1, 3), failed(2, 1)]);
    let r = w.run(FULL).unwrap();
    assert_eq!(r.failed_back, 1);
    assert_failed_back(&w, 2, EPISODE_2, "failed_grabs");
    assert_eq!(
        w.metrics
            .get("episodes_failed_back_total", &[("reason", "failed_grabs")]),
        1.0
    );
    assert!(w.metrics.render().contains("reason=\"failed_grabs\""));
}

#[test]
fn one_failed_grab_is_still_retried_on_nzb() {
    let w = world(false, vec![], false);
    history(&w, vec![failed(1, 1)]);
    w.run(FULL).unwrap();
    assert!(w.disk.requests().is_empty());
    assert!(w.nzb.with(|s| {
        s.episodes
            .iter()
            .any(|e| num(e, "id") == EPISODE_2 && e["monitored"] == true)
    }));
    assert!(w.row(2).is_none());
}

#[test]
fn failure_threshold_is_configurable() {
    let w = world(false, vec![], false);
    history(&w, vec![failed(1, 3), failed(2, 1)]);
    let mut cycle = w.cycle(FULL);
    cycle.settings.fallback_failures = 3;
    cycle.settings.fallback_no_release_hours = 0;
    cycle.run_cycle().unwrap();
    assert!(w.row(2).is_none());
}

#[test]
fn no_further_release_within_t_hours_fails_back() {
    let w = world(false, vec![], false);
    history(&w, vec![grabbed(1, 30), failed(2, 25)]);
    w.run(FULL).unwrap();
    assert_failed_back(&w, 2, EPISODE_2, "no_release");
    assert_eq!(
        w.metrics
            .get("episodes_failed_back_total", &[("reason", "no_release")]),
        1.0
    );
}

#[test]
fn no_release_trigger_waits_while_a_retry_is_possible() {
    for records in [
        // Failed 23 hours ago: Sonarr may still find another release.
        vec![failed(1, 23)],
        // A newer release was grabbed after the failure.
        vec![failed(1, 25), grabbed(2, 24)],
    ] {
        let w = world(false, vec![], false);
        history(&w, records);
        w.run(FULL).unwrap();
        assert!(w.disk.requests().is_empty());
        assert!(w.row(2).is_none());
    }
}

#[test]
fn auditor_unrecoverable_member_fails_back() {
    for (state, beyond_repair) in [("unrecoverable", false), ("degraded", true)] {
        let w = world(
            false,
            vec![member(SEV_PATH, state, true, T0, beyond_repair)],
            false,
        );
        w.run(FULL).unwrap();
        assert_failed_back(&w, 1, NZB_EPISODE, "auditor_unrecoverable");
        assert_eq!(
            w.metrics.get(
                "episodes_failed_back_total",
                &[("reason", "auditor_unrecoverable")]
            ),
            1.0
        );
        // A later cycle does not repeat it.
        w.run(FULL).unwrap();
        assert_eq!(w.disk.writes("POST", "/command").len(), 1);
    }
}

#[test]
fn degraded_without_beyond_repair_is_not_unrecoverable() {
    let w = world(
        false,
        vec![member(SEV_PATH, "degraded", true, T0, false)],
        false,
    );
    w.run(FULL).unwrap();
    assert!(w.disk.requests().is_empty());
    assert!(w.row(1).is_none());
}

#[test]
fn no_disk_request_unless_applied_and_allowed() {
    for trigger in ["failures", "no_release", "auditor"] {
        for o in [
            Opts {
                apply: true,
                disk_writes: false,
            },
            Opts {
                apply: false,
                disk_writes: true,
            },
            Opts {
                apply: false,
                disk_writes: false,
            },
        ] {
            let (records, members) = match trigger {
                "failures" => (vec![failed(1, 3), failed(2, 1)], vec![]),
                "no_release" => (vec![failed(1, 30)], vec![]),
                _ => (
                    vec![],
                    vec![member(SEV_PATH, "unrecoverable", true, T0, false)],
                ),
            };
            let w = world(false, members, false);
            history(&w, records);
            w.run(o).unwrap();
            assert!(
                w.disk.requests().is_empty(),
                "{trigger} apply={} disk={}",
                o.apply,
                o.disk_writes
            );
            assert_eq!(
                w.metrics
                    .get("episodes_failed_back_total", &[("reason", "failed_grabs")]),
                0.0
            );
            assert!(w.row(1).is_none() && w.row(2).is_none());
            assert!(w.catalog.active_swaps().unwrap().is_empty());
        }
    }
}

#[test]
fn fail_back_daily_cap_defers() {
    let mut w = world(false, vec![], false);
    w.max_per_day = 0;
    history(&w, vec![failed(1, 3), failed(2, 1)]);
    w.run(FULL).unwrap();
    assert!(w.disk.requests().is_empty());
    assert!(w.row(2).is_none());
}

// ---- configuration and the ladder --------------------------------------------------------

fn settings(extra: &[(&str, &str)]) -> Result<Box<SyncSettings>, nzbvfs_sync::ConfigError> {
    let mut pairs = vec![
        ("NZBVFS_SYNC", "1"),
        ("NZBVFS_SYNC_SONARR_DISK_URL", "http://127.0.0.1:1"),
        ("NZBVFS_SYNC_SONARR_DISK_API_KEY", "k1"),
        ("NZBVFS_SYNC_SONARR_NZB_URL", "http://127.0.0.1:2"),
        ("NZBVFS_SYNC_SONARR_NZB_API_KEY", "k2"),
    ];
    pairs.extend_from_slice(extra);
    let map: std::collections::HashMap<String, String> = pairs
        .into_iter()
        .map(|(k, v)| (k.to_string(), v.to_string()))
        .collect();
    match SyncConfig::from_lookup(move |n| map.get(n).cloned())? {
        SyncConfig::On(s) => Ok(s),
        SyncConfig::Off => unreachable!(),
    }
}

const APPLY: &[(&str, &str)] = &[("NZBVFS_SYNC_DRY_RUN", "0"), ("NZBVFS_SYNC_APPLY", "1")];

#[test]
fn disk_swap_needs_both_ladder_steps() {
    let with = |extra: &[(&str, &str)]| {
        let mut v = APPLY.to_vec();
        v.extend_from_slice(extra);
        settings(&v).unwrap().swap_to_disk_active()
    };
    assert!(!settings(&[]).unwrap().swap_to_disk_active());
    assert!(!with(&[]));
    assert!(!with(&[("NZBVFS_SYNC_ALLOW_DISK_WRITES", "1")]));
    // The swap-to-nzb step alone is not the swap-to-disk step.
    assert!(!with(&[
        ("NZBVFS_SYNC_ALLOW_DISK_WRITES", "1"),
        ("NZBVFS_SYNC_SWAP_TO_NZB", "1")
    ]));
    assert!(with(&[
        ("NZBVFS_SYNC_ALLOW_DISK_WRITES", "1"),
        ("NZBVFS_SYNC_SWAP_TO_DISK", "1")
    ]));
}

#[test]
fn swap_settings_have_defaults_and_are_read() {
    let d = settings(&[]).unwrap();
    assert_eq!(
        (
            d.max_swaps_per_day,
            d.fallback_failures,
            d.fallback_no_release_hours
        ),
        (20, 2, 24)
    );
    assert!(
        d.disk_root_folder.is_none()
            && d.disk_quality_profile_id.is_none()
            && d.mount_path.is_none()
    );
    let s = settings(&[
        ("NZBVFS_SYNC_MAX_SWAPS_PER_DAY", "5"),
        ("NZBVFS_SYNC_FALLBACK_FAILURES", "3"),
        ("NZBVFS_SYNC_FALLBACK_NO_RELEASE_HOURS", "48"),
        ("NZBVFS_SYNC_DISK_ROOT_FOLDER", "/tv"),
        ("NZBVFS_SYNC_DISK_QUALITY_PROFILE_ID", "4"),
        ("NZBVFS_SYNC_MOUNT_PATH", "/mnt/nzbvfs"),
    ])
    .unwrap();
    assert_eq!(
        (
            s.max_swaps_per_day,
            s.fallback_failures,
            s.fallback_no_release_hours
        ),
        (5, 3, 48)
    );
    assert_eq!(s.disk_root_folder.as_deref(), Some("/tv"));
    assert_eq!(s.disk_quality_profile_id, Some(4));
    assert_eq!(s.mount_path.as_deref(), Some("/mnt/nzbvfs"));
    assert!(settings(&[("NZBVFS_SYNC_MAX_SWAPS_PER_DAY", "-1")]).is_err());
}

#[test]
fn start_runs_the_swap_task_only_at_the_swap_step() {
    let on = |extra: &[(&str, &str)]| {
        let mut v = APPLY.to_vec();
        v.extend_from_slice(extra);
        SyncConfig::On(settings(&v).unwrap())
    };
    let stop = |h: nzbvfs_sync::SyncHandle| {
        h.stop.store(true, Ordering::Relaxed);
        h.thread.join().unwrap();
        if let Some(t) = h.swap_thread {
            t.join().unwrap();
        }
    };
    let catalog = Catalog::open_in_memory().unwrap();
    // Ladder step 3 (disk writes on, no swap step): no swap task.
    let h = nzbvfs_sync::start(
        &on(&[("NZBVFS_SYNC_ALLOW_DISK_WRITES", "1")]),
        &catalog,
        Arc::new(Metrics::new()),
    )
    .unwrap()
    .unwrap();
    assert!(h.swap_thread.is_none());
    stop(h);

    // Swap step on but no mount path: a start-up error, nothing runs.
    let both = [
        ("NZBVFS_SYNC_ALLOW_DISK_WRITES", "1"),
        ("NZBVFS_SYNC_SWAP_TO_DISK", "1"),
    ];
    let err = nzbvfs_sync::start(&on(&both), &catalog, Arc::new(Metrics::new()))
        .err()
        .unwrap();
    assert!(err.to_string().contains("NZBVFS_SYNC_MOUNT_PATH"));

    let mut with_mount = both.to_vec();
    with_mount.push(("NZBVFS_SYNC_MOUNT_PATH", "/mnt/nzbvfs"));
    let h = nzbvfs_sync::start(&on(&with_mount), &catalog, Arc::new(Metrics::new()))
        .unwrap()
        .unwrap();
    assert!(h.swap_thread.is_some());
    stop(h);
}
