//! T8: move a disk episode to Usenet after the probe gates (WI-4541, S6).
//!
//! Port of `tools/arr-sync/tests/test_probe.py` (and the disk-write gate of
//! `test_disk_gate.py`, which `nzbvfs-arr` covers per client). Both
//! Sonarr instances are mock servers on real sockets, so "no request reaches
//! the disk instance" is asserted on what the server saw.
//!
//! The world is one Severance episode owned by sonarr-disk with a 1080p WEB-DL
//! file; sonarr-nzb does not have the series yet. Each cycle builds a fresh
//! `SwapCycle` over the same catalogue, so every cycle is a restart.

use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpListener;
use std::sync::atomic::{AtomicBool, AtomicI64, Ordering};
use std::sync::{Arc, Mutex};

use nzbvfs_arr::{Instance, Side, SonarrV3};
use nzbvfs_catalog::{Catalog, SwapState};
use nzbvfs_sync::{
    DIR_TO_NZB, HealthError, HealthSource, LOCK_SECS, Metrics, PROBE_WINDOW_SECS, ProbeCycle,
    ProbeResult, ProbeSettings, Snapshot, SwapError, SyncConfig, SyncSettings,
};
use serde_json::{Value, json};

const T0: i64 = 1_800_000_000;
const HOUR: i64 = 3600;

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
    recycle_bin: String,
    profiles: Vec<Value>,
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
        ("GET", "/qualityprofile") => ok(json!(st.profiles)),
        ("GET", "/config/mediamanagement") => ok(json!({"recycleBin": st.recycle_bin})),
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

const DAY: i64 = 86_400;
const KEY: &str = "tvdb:371980";
const DISK_PATH: &str = "/tv/Severance/Season 01/Severance - S01E01.mkv";
const NZB_PATH: &str = "/mnt/nzbvfs/library/Severance/Season 01/Severance - S01E01.mkv";
const DISK_SERIES: i64 = 9;
const DISK_EPISODE: i64 = 901;
const DISK_FILE: i64 = 701;
const NZB_FILE: i64 = 801;
const Q_720: i64 = 3;
const Q_1080_WEB: i64 = 7;
const Q_BLURAY: i64 = 9;

// ---- the world ---------------------------------------------------------------

struct StubHealth(Arc<Mutex<Result<Snapshot, HealthError>>>);
impl HealthSource for StubHealth {
    fn snapshot(&self) -> Result<Snapshot, HealthError> {
        self.0.lock().unwrap().clone()
    }
}

/// The nzbvfs publication for the nzb file: `clean` full audits over `span_days`.
fn member(checked: i64, state: &str, clean: u32, span_days: i64) -> Value {
    let full = checked - DAY;
    json!({"path": NZB_PATH, "state": state, "confirmed": false,
           "checked_at": iso(checked), "full_checked_at": iso(full),
           "clean_full_audits": clean, "first_clean_at": iso(full - span_days * DAY)})
}

fn healthy(checked: i64) -> Value {
    member(checked, "healthy", 3, 30)
}

fn snapshot(tripped: bool, members: Vec<Value>) -> Snapshot {
    Snapshot::from_json(&json!({"tripped": tripped, "members": members})).unwrap()
}

fn episode(id: i64, series: i64, number: u32, file: i64, monitored: bool) -> Value {
    json!({"id": id, "seriesId": series, "tvdbId": 371980, "seasonNumber": 1,
           "episodeNumber": number, "episodeFileId": file, "hasFile": file != 0,
           "monitored": monitored})
}

fn profile(id: i64) -> Value {
    let item = |q: i64| json!({"quality": {"id": q}, "items": [], "allowed": true});
    json!({"id": id, "name": "p", "items": [item(Q_720), item(Q_1080_WEB), item(Q_BLURAY)]})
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
    probes_per_day: u32,
    require_bin: bool,
}

#[derive(Clone, Copy)]
struct Opts {
    apply: bool,
    disk_writes: bool,
    swap_to_usenet: bool,
    /// Open the disk client's own write gate.
    gate_open: bool,
}
const FULL: Opts = Opts {
    apply: true,
    disk_writes: true,
    swap_to_usenet: true,
    gate_open: true,
};

fn world(recycle_bin: &str) -> World {
    let disk = Mock::start(State {
        series: vec![
            json!({"id": DISK_SERIES, "tvdbId": 371980, "title": "Severance",
                            "path": "/tv/Severance", "qualityProfileId": 4}),
        ],
        episodes: vec![
            episode(DISK_EPISODE, DISK_SERIES, 1, DISK_FILE, true),
            episode(902, DISK_SERIES, 2, 0, false),
        ],
        files: vec![
            json!({"id": DISK_FILE, "seriesId": DISK_SERIES, "seasonNumber": 1,
                           "path": DISK_PATH,
                           "quality": {"quality": {"id": Q_1080_WEB}}}),
        ],
        profiles: vec![profile(4)],
        recycle_bin: recycle_bin.to_string(),
        ..State::default()
    });
    let nzb = Mock::start(State {
        lookup: vec![json!({"tvdbId": 371980, "title": "Severance", "path": "",
                            "titleSlug": "severance"})],
        episodes_on_add: vec![episode(0, 0, 1, 0, false)],
        profiles: vec![profile(2)],
        ..State::default()
    });
    let catalog = Catalog::open_in_memory().unwrap();
    catalog.enable_sync_schema().unwrap();
    NOW.store(T0, Ordering::Relaxed);
    World {
        disk,
        nzb,
        health: Arc::new(Mutex::new(Ok(snapshot(false, vec![])))),
        catalog,
        clock: Arc::new(AtomicI64::new(T0)),
        enabled: Arc::new(AtomicBool::new(true)),
        metrics: Arc::new(Metrics::new()),
        max_per_day: 20,
        probes_per_day: 3,
        require_bin: true,
    }
}

impl World {
    fn set_time(&self, t: i64) {
        self.clock.store(t, Ordering::Relaxed);
        NOW.store(t, Ordering::Relaxed);
    }

    fn members(&self, members: Vec<Value>) {
        *self.health.lock().unwrap() = Ok(snapshot(false, members));
    }

    fn cycle(&self, o: Opts) -> ProbeCycle {
        let enabled = self.enabled.clone();
        let clock = self.clock.clone();
        ProbeCycle {
            disk: self.disk.instance("sonarr-disk", Side::Disk, o.gate_open),
            nzb: self.nzb.instance("sonarr-nzb", Side::Nzb, true),
            health: Box::new(StubHealth(self.health.clone())),
            catalog: self.catalog.clone(),
            metrics: self.metrics.clone(),
            settings: ProbeSettings {
                apply: o.apply,
                allow_disk_writes: o.disk_writes,
                swap_to_usenet: o.swap_to_usenet,
                max_swaps_per_day: self.max_per_day,
                probes_per_day: self.probes_per_day,
                nzb_root_folder: Some("/mnt/nzbvfs/library".into()),
                nzb_quality_profile_id: None,
                require_recycle_bin: self.require_bin,
            },
            enabled: Box::new(move || enabled.load(Ordering::Relaxed)),
            now: Box::new(move || clock.load(Ordering::Relaxed)),
        }
    }

    fn run(&self) -> ProbeResult {
        self.try_run().unwrap()
    }

    fn try_run(&self) -> Result<ProbeResult, SwapError> {
        self.cycle(FULL).run_cycle()
    }

    fn row(&self) -> Option<nzbvfs_catalog::SwapRecord> {
        self.catalog.swap(KEY, 1, 1).unwrap()
    }

    fn step(&self) -> String {
        self.row().unwrap().step
    }

    fn ctx(&self) -> Value {
        serde_json::from_str(&self.catalog.swap_ctx(KEY, 1, 1).unwrap()).unwrap()
    }

    /// Stand in for sonarr-nzb importing the probe's download.
    fn import_nzb(&self, quality: i64) {
        self.nzb.with(|s| {
            let series = num(&s.episodes[0], "seriesId");
            s.files.push(
                json!({"id": NZB_FILE, "seriesId": series, "seasonNumber": 1,
                                "path": NZB_PATH, "quality": {"quality": {"id": quality}}}),
            );
            s.episodes[0]["episodeFileId"] = json!(NZB_FILE);
            s.episodes[0]["hasFile"] = json!(true);
        });
    }

    fn disk_deletes(&self) -> usize {
        self.disk.writes("DELETE", "").len()
    }

    fn disk_episode_monitored(&self) -> bool {
        self.disk.with(|s| {
            s.episodes
                .iter()
                .any(|e| num(e, "id") == DISK_EPISODE && e["monitored"] == true)
        })
    }

    fn disk_has_file(&self, id: i64) -> bool {
        self.disk
            .with(|s| s.files.iter().any(|f| num(f, "id") == id))
    }

    fn locked(&self) -> bool {
        self.catalog
            .episode_locked(KEY, 1, 1, self.clock.load(Ordering::Relaxed))
            .unwrap()
    }

    /// Probe started, gates passed on an audit at T0+1h, awaiting the sample audit.
    fn to_await_audit(&self) {
        self.run();
        self.import_nzb(Q_BLURAY);
        self.set_time(T0 + HOUR);
        self.members(vec![healthy(T0 - DAY)]);
        self.run();
        assert_eq!(self.step(), "probe_wait");
    }

    /// Gates pass and a healthy audit lands, but the cap (0 a day) holds the swap.
    fn hold_at_recycle_check(&mut self) {
        self.max_per_day = 0;
        self.to_await_audit();
        self.set_time(T0 + 2 * HOUR);
        self.members(vec![healthy(T0 + 2 * HOUR)]);
        self.run();
        assert_eq!(self.step(), "await_audit");
        assert_eq!(self.row().unwrap().state, SwapState::Active);
    }

    fn assert_probe_started(&self) {
        assert_eq!(self.nzb.writes("POST", "/series").len(), 1);
        self.nzb.with(|s| {
            assert_eq!(s.series.len(), 1);
            assert_eq!(s.series[0]["tvdbId"], 371980);
            assert_eq!(s.episodes.len(), 1);
            assert_eq!(s.episodes[0]["monitored"], true);
        });
        assert_eq!(self.nzb.writes("POST", "/command").len(), 1);
        assert!(self.disk_episode_monitored());
        assert!(self.disk_has_file(DISK_FILE));
        assert!(self.disk.all_writes().is_empty());
    }

    fn assert_swapped(&self) {
        assert!(!self.disk_episode_monitored());
        assert!(!self.disk_has_file(DISK_FILE));
        assert_eq!(
            self.disk
                .writes("DELETE", &format!("/episodefile/{DISK_FILE}"))
                .len(),
            1
        );
        self.nzb.with(|s| {
            assert_eq!(s.episodes[0]["monitored"], true);
            assert!(s.files.iter().any(|f| num(f, "id") == NZB_FILE));
        });
        let row = self.row().unwrap();
        assert_eq!(row.state, SwapState::Done);
        assert_eq!(self.ctx()["outcome"], "swapped");
        assert!(self.locked());
    }

    fn assert_dropped(&self) {
        assert!(self.disk_episode_monitored());
        assert!(self.disk_has_file(DISK_FILE));
        assert_eq!(self.disk_deletes(), 0, "a drop never deletes a disk file");
        self.nzb.with(|s| {
            assert!(!s.files.iter().any(|f| num(f, "id") == NZB_FILE));
            assert_eq!(s.episodes[0]["monitored"], false);
        });
        let row = self.row().unwrap();
        assert_eq!(row.state, SwapState::Cancelled);
        assert_eq!(self.ctx()["outcome"], "dropped");
        assert!(self.locked());
    }
}

// ---- T8: the gates and the swap ---------------------------------------------------

#[test]
fn probe_keeps_disk_ownership_and_file_while_nzb_searches() {
    let w = world("/recycle");
    let r = w.run();
    assert_eq!(r.started, 1);
    w.assert_probe_started();
    assert_eq!(w.step(), "probe_search");
    assert_eq!(w.row().unwrap().direction, DIR_TO_NZB);
    assert_eq!(w.row().unwrap().state, SwapState::Active);
}

#[test]
fn gates_pass_then_a_fresh_healthy_audit_swaps_to_usenet() {
    let w = world("/recycle");
    w.to_await_audit();
    assert_eq!(w.step(), "probe_wait");
    assert!(
        w.disk.all_writes().is_empty(),
        "no disk write before the sample audit"
    );

    w.set_time(T0 + 2 * HOUR);
    w.members(vec![healthy(T0 + 2 * HOUR)]);
    let r = w.run();
    assert_eq!(r.completed, 1);
    w.assert_swapped();
}

#[test]
fn each_gate_blocks_alone_and_the_probe_is_dropped() {
    for case in [
        "quality_lower",
        "degraded",
        "two_audits",
        "short_span",
        "not_imported",
    ] {
        let w = world("/recycle");
        w.run();
        if case != "not_imported" {
            w.import_nzb(if case == "quality_lower" {
                Q_720
            } else {
                Q_BLURAY
            });
        }
        let state = if case == "degraded" {
            "degraded"
        } else {
            "healthy"
        };
        let clean = if case == "two_audits" { 2 } else { 3 };
        let span = if case == "short_span" { 10 } else { 30 };
        w.members(vec![member(T0, state, clean, span)]);
        w.set_time(T0 + HOUR);
        w.run();
        if ["two_audits", "short_span", "not_imported"].contains(&case) {
            assert_eq!(w.row().unwrap().state, SwapState::Active, "{case}");
            assert_eq!(w.disk_deletes(), 0, "{case}");
            w.set_time(T0 + PROBE_WINDOW_SECS + HOUR);
            w.run();
        }
        w.assert_dropped();
        assert!(
            w.disk.all_writes().is_empty(),
            "{case}: no disk write at all"
        );
    }
}

#[test]
fn audit_after_the_gates_that_is_not_healthy_drops_before_any_disk_write() {
    let w = world("/recycle");
    w.to_await_audit();
    w.set_time(T0 + 2 * HOUR);
    w.members(vec![member(T0 + 2 * HOUR, "degraded", 3, 30)]);
    w.run();
    w.assert_dropped();
    assert!(w.disk.all_writes().is_empty());
}

/// The cancel path: the disk monitor was cleared and the nzb copy monitored,
/// then the sample audit in the delete cycle fails. The disk monitor comes
/// back, the nzb file is unlinked, the disk file is never touched.
#[test]
fn failed_audit_in_the_delete_cycle_cancels_and_restores_the_disk_monitor() {
    let w = world("/recycle");
    w.to_await_audit();
    // The audit predates swap_at, so the delete waits at its step.
    w.set_time(T0 + 2 * HOUR);
    w.members(vec![healthy(T0 + 2 * HOUR - 1)]);
    w.run();
    assert_eq!(w.step(), "swap_nzb_monitor");
    assert!(!w.disk_episode_monitored(), "the disk monitor was cleared");
    assert_eq!(w.disk_deletes(), 0);

    w.set_time(T0 + 3 * HOUR);
    w.members(vec![member(T0 + 3 * HOUR, "degraded", 3, 30)]);
    w.run();
    w.assert_dropped();
    assert_eq!(
        w.disk.writes("PUT", "").len(),
        2,
        "unmonitored, then restored"
    );
    assert_eq!(w.disk_deletes(), 0);
}

/// A crash in the middle of a drop: the intent was recorded first, so the
/// next cycle finishes it without re-judging the gates.
#[test]
fn a_drop_interrupted_by_a_crash_finishes_on_restart() {
    let w = world("/recycle");
    w.to_await_audit();
    w.set_time(T0 + 2 * HOUR);
    w.members(vec![healthy(T0 + 2 * HOUR - 1)]);
    w.run();
    w.set_time(T0 + 3 * HOUR);
    w.members(vec![member(T0 + 3 * HOUR, "degraded", 3, 30)]);
    // The nzb file is unlinked, then the answer is lost.
    w.nzb
        .with(|s| s.fail_after = Some("DELETE /episodefile".into()));
    assert!(w.try_run().unwrap().errors > 0);
    assert_eq!(w.row().unwrap().state, SwapState::Active);
    assert!(w.ctx()["drop_reason"].as_str().is_some());
    w.set_time(T0 + 4 * HOUR);
    w.run();
    w.assert_dropped();
    assert_eq!(w.nzb.writes("DELETE", "").len(), 1, "unlinked once");
    assert_eq!(
        w.disk.writes("PUT", "").len(),
        2,
        "the monitor restored once"
    );
}

/// Hourly cycles, each a restart. A write that lands and then reports an
/// error is the crash between a write and its record.
#[test]
fn restart_after_each_write_is_safe() {
    for (host, pattern) in [
        ("nzb", "POST /series"),
        ("nzb", "PUT /episode"),
        ("nzb", "POST /command"),
        ("disk", "PUT /episode"),
        ("disk", "DELETE /episodefile"),
    ] {
        let w = world("/recycle");
        let mock = if host == "disk" { &w.disk } else { &w.nzb };
        mock.with(|s| s.fail_after = Some(pattern.to_string()));
        for hour in 0..24 {
            w.set_time(T0 + hour * HOUR);
            w.members(vec![healthy(T0 + hour * HOUR)]);
            if hour >= 1 && w.nzb.with(|s| s.files.is_empty() && !s.episodes.is_empty()) {
                w.import_nzb(Q_BLURAY);
            }
            let _ = w.try_run();
        }
        assert!(
            mock.with(|s| s.fail_after.is_none()),
            "{pattern}: the crash happened"
        );
        assert_eq!(w.nzb.writes("POST", "/series").len(), 1, "{pattern}");
        assert_eq!(
            w.disk_deletes(),
            1,
            "{pattern}: the disk file is deleted once"
        );
        w.assert_swapped();
    }
}

#[test]
fn cap_held_swap_never_deletes_on_an_audit_from_before_the_hold() {
    let mut w = world("/recycle");
    w.hold_at_recycle_check();

    // A day later the cap lets the swap through. The newest audit is still the pre-hold one.
    w.max_per_day = 20;
    w.set_time(T0 + DAY + 2 * HOUR);
    w.run();
    assert_eq!(w.step(), "swap_nzb_monitor");
    assert_eq!(w.ctx()["swap_at"], T0 + DAY + 2 * HOUR);
    assert_eq!(w.disk_deletes(), 0);
    assert!(w.disk_has_file(DISK_FILE));

    // More cycles on that same stale audit still delete nothing.
    w.set_time(T0 + DAY + 5 * HOUR);
    w.run();
    assert_eq!(w.disk_deletes(), 0);
    assert!(w.disk_has_file(DISK_FILE));

    // Only a healthy audit checked after swap_at lets the delete go ahead.
    w.set_time(T0 + DAY + 6 * HOUR);
    w.members(vec![healthy(T0 + DAY + 6 * HOUR)]);
    w.run();
    w.assert_swapped();
}

#[test]
fn delete_refuses_a_disk_file_that_is_not_the_probed_one() {
    let mut w = world("/recycle");
    w.hold_at_recycle_check();

    // While the swap is held, the disk episode gets a different file the gates never judged.
    let replacement = 702;
    w.disk.with(|s| {
        s.files.push(
            json!({"id": replacement, "seriesId": DISK_SERIES, "seasonNumber": 1,
                            "path": "/tv/Severance/Season 01/Severance - S01E01 (2).mkv",
                            "quality": {"quality": {"id": Q_BLURAY}}}),
        );
        s.episodes[0]["episodeFileId"] = json!(replacement);
    });
    w.max_per_day = 20;
    w.set_time(T0 + DAY + 2 * HOUR);
    w.members(vec![healthy(T0 + DAY + 2 * HOUR)]);
    w.run();
    w.run();

    assert_eq!(w.row().unwrap().state, SwapState::Cancelled);
    assert_eq!(w.disk_deletes(), 0);
    assert!(w.disk_has_file(replacement));
    assert!(w.disk_episode_monitored(), "the disk monitor is restored");
}

/// Never delete before the gates pass: a row that somehow reached the delete
/// step with no recorded gate pass is cancelled, not acted on.
#[test]
fn a_file_is_never_deleted_without_the_recorded_gate_pass() {
    let w = world("/recycle");
    w.run();
    w.import_nzb(Q_BLURAY);
    // Forge a row at the last step before the delete with healthy audits,
    // but with no `gates_at` in its context.
    let mut ctx = w.ctx();
    ctx["swap_at"] = json!(T0);
    w.catalog
        .set_swap_ctx(KEY, 1, 1, &ctx.to_string(), T0)
        .unwrap();
    w.catalog
        .record_swap_step(KEY, 1, 1, "swap_nzb_monitor", T0)
        .unwrap();
    w.set_time(T0 + HOUR);
    w.members(vec![healthy(T0 + HOUR)]);
    w.run();
    assert_eq!(w.disk_deletes(), 0);
    assert!(w.disk_has_file(DISK_FILE));
    assert_eq!(w.row().unwrap().state, SwapState::Cancelled);
}

/// No path deletes a disk file before the gates pass: across every blocked
/// scenario above no DELETE reached the disk mock. Here the one that matters
/// most, a quality-lower nzb copy that is otherwise perfect.
#[test]
fn a_lower_quality_copy_never_costs_the_disk_file() {
    let w = world("/recycle");
    w.run();
    w.import_nzb(Q_720);
    for hour in 1..=5 {
        w.set_time(T0 + hour * HOUR);
        w.members(vec![healthy(T0 + hour * HOUR)]);
        w.run();
    }
    assert_eq!(w.disk_deletes(), 0);
    assert!(w.disk_has_file(DISK_FILE));
    assert!(w.disk.all_writes().is_empty());
}

// ---- T8: guards ----------------------------------------------------------------------

#[test]
fn missing_recycle_bin_refuses_the_delete_and_counts_it() {
    let w = world("");
    w.to_await_audit();
    w.set_time(T0 + 2 * HOUR);
    w.members(vec![healthy(T0 + 2 * HOUR)]);
    let r = w.run();

    assert_eq!(r.refused, 1);
    assert_eq!(w.step(), "await_audit");
    assert_eq!(w.row().unwrap().state, SwapState::Active);
    assert!(w.disk_episode_monitored());
    assert!(w.disk.all_writes().is_empty());
    assert!(
        w.metrics
            .get("swap_refused_total", &[("reason", "recycle_bin_missing")])
            >= 1.0
    );
}

#[test]
fn recycle_bin_off_switch_allows_the_delete_without_one() {
    let mut w = world("");
    w.require_bin = false;
    w.to_await_audit();
    w.set_time(T0 + 2 * HOUR);
    w.members(vec![healthy(T0 + 2 * HOUR)]);
    w.run();
    w.assert_swapped();
    assert_eq!(
        w.metrics
            .get("swap_refused_total", &[("reason", "recycle_bin_missing")]),
        0.0
    );
}

#[test]
fn daily_swap_cap_defers_before_any_disk_write() {
    let mut w = world("/recycle");
    w.hold_at_recycle_check();
    assert!(w.disk.all_writes().is_empty());
}

#[test]
fn zero_probes_per_day_starts_nothing() {
    let mut w = world("/recycle");
    w.probes_per_day = 0;
    let r = w.run();
    assert_eq!(r.started, 0);
    assert!(w.nzb.all_writes().is_empty() && w.disk.all_writes().is_empty());
}

#[test]
fn probes_per_day_caps_new_probes() {
    let w = world("/recycle");
    w.disk.with(|s| {
        s.episodes.push(episode(903, DISK_SERIES, 3, 702, true));
        s.episodes.push(episode(904, DISK_SERIES, 4, 703, true));
    });
    w.nzb.with(|s| {
        s.episodes_on_add = (1..=4).map(|n| episode(0, 0, n, 0, false)).collect();
    });
    let mut w = w;
    w.probes_per_day = 2;
    assert_eq!(w.run().started, 2);
    assert_eq!(w.run().started, 0, "the day's quota is spent");
}

#[test]
fn tripped_breaker_starts_and_advances_nothing() {
    let w = world("/recycle");
    *w.health.lock().unwrap() = Ok(snapshot(true, vec![]));
    let r = w.run();
    assert!(r.tripped);
    assert!(w.nzb.all_writes().is_empty() && w.disk.all_writes().is_empty());
}

#[test]
fn unreadable_health_fails_closed() {
    let w = world("/recycle");
    *w.health.lock().unwrap() = Err(HealthError("no answer".into()));
    assert!(w.try_run().is_err());
    assert!(w.nzb.requests().is_empty() && w.disk.requests().is_empty());
}

// ---- flags off, no request reaches the disk instance ---------------------------------------

#[test]
fn with_any_flag_off_no_request_reaches_either_instance() {
    for (apply, disk_writes, swap) in [
        (false, false, false),
        (true, false, false),
        (true, true, false),
        (true, false, true),
        (false, true, true),
    ] {
        let w = world("/recycle");
        let o = Opts {
            apply,
            disk_writes,
            swap_to_usenet: swap,
            gate_open: true,
        };
        let r = w.cycle(o).run_cycle().unwrap();
        assert!(r.disabled, "{apply}/{disk_writes}/{swap}");
        assert!(w.disk.requests().is_empty(), "{apply}/{disk_writes}/{swap}");
        assert!(w.nzb.requests().is_empty(), "{apply}/{disk_writes}/{swap}");
        assert!(w.catalog.active_swaps().unwrap().is_empty());
    }
}

/// A row already in flight is not advanced when a flag goes off.
#[test]
fn a_flag_turned_off_mid_swap_stops_it_and_resuming_repeats_no_write() {
    let w = world("/recycle");
    w.to_await_audit();
    let before_disk = w.disk.requests().len();
    let before_nzb = w.nzb.requests().len();
    let off = Opts {
        swap_to_usenet: false,
        ..FULL
    };
    w.set_time(T0 + 2 * HOUR);
    w.members(vec![healthy(T0 + 2 * HOUR)]);
    assert!(w.cycle(off).run_cycle().unwrap().disabled);
    assert_eq!(w.disk.requests().len(), before_disk);
    assert_eq!(w.nzb.requests().len(), before_nzb);
    assert_eq!(w.step(), "probe_wait");

    // The master flag off mid-step: nothing runs either.
    w.enabled.store(false, Ordering::Relaxed);
    assert!(w.run().disabled);
    assert_eq!(w.step(), "probe_wait");

    // Back on: it carries on and writes each thing once.
    w.enabled.store(true, Ordering::Relaxed);
    w.run();
    w.assert_swapped();
    assert_eq!(w.nzb.writes("POST", "/series").len(), 1);
    assert_eq!(w.disk_deletes(), 1);
    assert_eq!(w.disk.writes("PUT", "").len(), 1);
}

/// The S1 gate is a second lock: a closed disk client turns a disk write into
/// an error, and the file stays.
#[test]
fn a_closed_disk_gate_stops_the_disk_steps() {
    let w = world("/recycle");
    w.to_await_audit();
    w.set_time(T0 + 2 * HOUR);
    w.members(vec![healthy(T0 + 2 * HOUR)]);
    let closed = Opts {
        gate_open: false,
        ..FULL
    };
    assert!(w.cycle(closed).run_cycle().unwrap().errors > 0);
    assert!(w.disk.all_writes().is_empty());
    assert!(w.disk_has_file(DISK_FILE));
    assert_ne!(w.row().unwrap().state, SwapState::Done);
}

// ---- gate thresholds and constants ----------------------------------------------------------

#[test]
fn probe_gate_thresholds_match_the_design() {
    let parsed = |m: Value| {
        snapshot(false, vec![m])
            .get(NZB_PATH)
            .cloned()
            .unwrap()
            .clean_for_probe()
    };
    assert!(parsed(member(T0, "healthy", 3, 30)));
    assert!(!parsed(member(T0, "healthy", 2, 30)));
    assert!(!parsed(member(T0, "healthy", 3, 20)));
    assert!(!parsed(member(T0, "degraded", 3, 30)));
    assert_eq!(nzbvfs_sync::PROBE_MIN_CLEAN_FULL_AUDITS, 3);
    assert_eq!(nzbvfs_sync::PROBE_MIN_CLEAN_SPAN_SECS, 21 * DAY);
}

#[test]
fn probe_window_and_lock_constants_are_the_design_values() {
    assert_eq!(PROBE_WINDOW_SECS, 30 * DAY);
    assert_eq!(LOCK_SECS, 30 * DAY);
}

// ---- configuration -------------------------------------------------------------------------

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
        SyncConfig::Off => panic!("sync is on"),
    }
}

#[test]
fn swap_to_usenet_is_off_by_default_and_needs_the_whole_ladder() {
    let d = settings(&[]).unwrap();
    assert!(!d.swap_to_nzb_active());
    assert!(d.require_recycle_bin);
    assert_eq!(d.probes_per_day, 3);
    let apply = [("NZBVFS_SYNC_DRY_RUN", "0"), ("NZBVFS_SYNC_APPLY", "1")];
    let with = |extra: &[(&str, &str)]| {
        let mut v = apply.to_vec();
        v.extend_from_slice(extra);
        settings(&v).unwrap().swap_to_nzb_active()
    };
    assert!(!with(&[]));
    assert!(!with(&[("NZBVFS_SYNC_ALLOW_DISK_WRITES", "1")]));
    assert!(with(&[
        ("NZBVFS_SYNC_ALLOW_DISK_WRITES", "1"),
        ("NZBVFS_SYNC_SWAP_TO_NZB", "1")
    ]));
    assert!(
        settings(&[("NZBVFS_SYNC_SWAP_TO_NZB", "1")]).is_err(),
        "the step needs disk writes on"
    );
}

#[test]
fn recycle_bin_guard_and_probe_settings_read_both_ways() {
    assert!(
        !settings(&[("NZBVFS_SYNC_REQUIRE_RECYCLE_BIN", "0")])
            .unwrap()
            .require_recycle_bin
    );
    let s = settings(&[
        ("NZBVFS_SYNC_PROBES_PER_DAY", "5"),
        ("NZBVFS_SYNC_NZB_ROOT_FOLDER", "/lib"),
        ("NZBVFS_SYNC_NZB_QUALITY_PROFILE_ID", "2"),
    ])
    .unwrap();
    assert_eq!(s.probes_per_day, 5);
    assert_eq!(s.nzb_root_folder.as_deref(), Some("/lib"));
    assert_eq!(s.nzb_quality_profile_id, Some(2));
    assert!(settings(&[("NZBVFS_SYNC_PROBES_PER_DAY", "x")]).is_err());
}

#[test]
fn start_runs_the_probe_task_only_at_the_swap_to_usenet_step() {
    let on = |extra: &[(&str, &str)]| {
        let mut v = vec![("NZBVFS_SYNC_DRY_RUN", "0"), ("NZBVFS_SYNC_APPLY", "1")];
        v.extend_from_slice(extra);
        SyncConfig::On(settings(&v).unwrap())
    };
    let stop = |h: nzbvfs_sync::SyncHandle| {
        h.stop.store(true, Ordering::Relaxed);
        h.thread.join().unwrap();
        if let Some(t) = h.probe_thread {
            t.join().unwrap();
        }
    };
    let catalog = Catalog::open_in_memory().unwrap();
    let h = nzbvfs_sync::start(
        &on(&[("NZBVFS_SYNC_ALLOW_DISK_WRITES", "1")]),
        &catalog,
        Arc::new(Metrics::new()),
    )
    .unwrap()
    .unwrap();
    assert!(h.probe_thread.is_none());
    stop(h);

    let both = [
        ("NZBVFS_SYNC_ALLOW_DISK_WRITES", "1"),
        ("NZBVFS_SYNC_SWAP_TO_NZB", "1"),
    ];
    let err = nzbvfs_sync::start(&on(&both), &catalog, Arc::new(Metrics::new()))
        .err()
        .unwrap();
    assert!(err.to_string().contains("NZBVFS_SYNC_MOUNT_PATH"));
    let mut v = both.to_vec();
    v.push(("NZBVFS_SYNC_MOUNT_PATH", "/mnt/nzbvfs"));
    let err = nzbvfs_sync::start(&on(&v), &catalog, Arc::new(Metrics::new()))
        .err()
        .unwrap();
    assert!(err.to_string().contains("NZBVFS_SYNC_NZB_ROOT_FOLDER"));
    v.push(("NZBVFS_SYNC_NZB_ROOT_FOLDER", "/lib"));
    let h = nzbvfs_sync::start(&on(&v), &catalog, Arc::new(Metrics::new()))
        .unwrap()
        .unwrap();
    assert!(h.probe_thread.is_some());
    stop(h);
}

// ---- WI-4660 follow-ups ---------------------------------------------------------

fn pair(w: &World, with_catalog: bool, preview: bool) -> nzbvfs_sync::PairSyncer {
    nzbvfs_sync::PairSyncer {
        disk: w.disk.instance("sonarr-disk", Side::Disk, false),
        nzb: w.nzb.instance("sonarr-nzb", Side::Nzb, false),
        metrics: w.metrics.clone(),
        tag_disk: "owner:disk".into(),
        tag_nzb: "owner:nzb".into(),
        probes: Default::default(),
        catalog: with_catalog.then(|| w.catalog.clone()),
        probe_preview: preview.then(|| nzbvfs_sync::ProbePreview {
            probes_per_day: 3,
            nzb_root_folder: Some("/mnt/nzbvfs/library".into()),
        }),
        follow_new: None,
        mirror_search: None,
    }
}

#[test]
fn planner_leaves_an_in_flight_probe_alone() {
    let w = world("/recycle");
    assert_eq!(w.run().started, 1);
    // Without the catalogue the planner sees a monitored pair and acts on it.
    let blind = pair(&w, false, false).run_cycle().unwrap();
    assert!(
        blind.actions >= 1,
        "the probe episode is plannable: {blind:?}"
    );
    // With open probe rows fed in, it is skipped.
    let aware = pair(&w, true, false).run_cycle().unwrap();
    assert_eq!(aware.actions, 0, "{aware:?}");
}

#[test]
fn dry_run_preview_makes_only_gets_and_writes_nothing() {
    let w = world("/recycle");
    let r = pair(&w, true, true).run_cycle().unwrap();
    assert_eq!(r.tagged, 0);
    assert!(!w.disk.requests().is_empty(), "the preview reads");
    assert!(w.disk.all_writes().is_empty());
    assert!(w.nzb.all_writes().is_empty());
    assert!(w.catalog.active_swaps().unwrap().is_empty());
    assert_eq!(
        w.catalog
            .swap_starts_today(nzbvfs_sync::PROBE_COUNT, T0)
            .unwrap(),
        0
    );
}

#[test]
fn one_failing_row_does_not_abort_the_cycle() {
    let w = world("/recycle");
    // A row with an unknown step fails; it sorts before the real probe.
    w.catalog
        .restart_swap("tvdb:1", 1, 1, DIR_TO_NZB, "{}", T0 - 10)
        .unwrap();
    w.catalog
        .record_swap_step("tvdb:1", 1, 1, "bogus", T0 - 10)
        .unwrap();
    let r = w.try_run().unwrap();
    assert_eq!(r.errors, 1);
    assert_eq!(r.started, 1, "the real probe still started");
}
