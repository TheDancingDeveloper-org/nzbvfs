//! T5 (flag off: absent) and T6 (off mid-swap, on again: resume, no repeated
//! write), plus the ladder checks (WI-4539).

use std::cell::Cell;
use std::collections::HashMap;
use std::net::TcpListener;
use std::sync::Arc;

use nzbvfs_catalog::{Catalog, SwapState};
use nzbvfs_sync::{DriveOutcome, Metrics, StepExecutor, SwapId, SyncConfig, drive_swap, start};

fn lookup(pairs: &[(&str, &str)]) -> impl Fn(&str) -> Option<String> {
    let map: HashMap<String, String> = pairs
        .iter()
        .map(|(k, v)| (k.to_string(), v.to_string()))
        .collect();
    move |name| map.get(name).cloned()
}

const BOTH: &[(&str, &str)] = &[
    ("NZBVFS_SYNC", "1"),
    ("NZBVFS_SYNC_SONARR_DISK_URL", "http://127.0.0.1:1"),
    ("NZBVFS_SYNC_SONARR_DISK_API_KEY", "k1"),
    ("NZBVFS_SYNC_SONARR_NZB_URL", "http://127.0.0.1:2"),
    ("NZBVFS_SYNC_SONARR_NZB_API_KEY", "k2"),
];

fn with(extra: &[(&str, &str)]) -> Result<SyncConfig, nzbvfs_sync::ConfigError> {
    let mut all: Vec<(&str, &str)> = BOTH.to_vec();
    all.extend_from_slice(extra);
    SyncConfig::from_lookup(lookup(&all))
}

#[test]
fn t5_flag_off_is_absent() {
    // A listener stands in for an arr: nothing may connect to it.
    let arr = TcpListener::bind("127.0.0.1:0").unwrap();
    arr.set_nonblocking(true).unwrap();
    let url = format!("http://{}", arr.local_addr().unwrap());

    // Default off, and off with junk in every other sync setting: still Off,
    // and no URL or key is required.
    for pairs in [
        vec![],
        vec![("NZBVFS_SYNC", "off")],
        vec![
            ("NZBVFS_SYNC", "0"),
            ("NZBVFS_SYNC_APPLY", "banana"),
            ("NZBVFS_SYNC_SONARR_DISK_URL", url.as_str()),
        ],
    ] {
        let config = SyncConfig::from_lookup(lookup(&pairs)).unwrap();
        assert_eq!(config, SyncConfig::Off);
        assert!(!config.routes_enabled());

        let catalog = Catalog::open_in_memory().unwrap();
        let handle = start(&config, &catalog, Arc::new(Metrics::new())).unwrap();
        assert!(handle.is_none(), "no sync task with the flag off");
        assert!(
            catalog.sync_tables().unwrap().is_empty(),
            "no sync table written with the flag off"
        );
    }
    assert!(
        matches!(arr.accept(), Err(e) if e.kind() == std::io::ErrorKind::WouldBlock),
        "no arr connection with the flag off"
    );
}

#[test]
fn flag_on_creates_tables_and_stops_cleanly() {
    let config = with(&[]).unwrap();
    assert!(config.is_on() && config.routes_enabled());
    let catalog = Catalog::open_in_memory().unwrap();
    let handle = start(&config, &catalog, Arc::new(Metrics::new()))
        .unwrap()
        .expect("task runs with the flag on");
    handle
        .stop
        .store(true, std::sync::atomic::Ordering::Relaxed);
    handle.thread.join().unwrap();
    assert!(
        catalog
            .sync_tables()
            .unwrap()
            .contains(&"sync_swaps".into())
    );
}

#[test]
fn one_instance_is_a_start_up_error() {
    let only_disk = SyncConfig::from_lookup(lookup(&[
        ("NZBVFS_SYNC", "1"),
        ("NZBVFS_SYNC_SONARR_DISK_URL", "http://a"),
        ("NZBVFS_SYNC_SONARR_DISK_API_KEY", "k"),
    ]));
    assert!(only_disk.unwrap_err().0.contains("only the disk instance"));
    let none = SyncConfig::from_lookup(lookup(&[("NZBVFS_SYNC", "1")]));
    assert!(none.unwrap_err().0.contains("no instance"));
    let half = SyncConfig::from_lookup(lookup(&[
        ("NZBVFS_SYNC", "1"),
        ("NZBVFS_SYNC_SONARR_DISK_URL", "http://a"),
    ]));
    assert!(half.unwrap_err().0.contains("API_KEY"));
}

#[test]
fn the_ladder_is_checked_and_each_setting_is_separate() {
    let level = |extra: &[(&str, &str)]| match with(extra).unwrap() {
        SyncConfig::On(s) => s.ladder.level(),
        SyncConfig::Off => unreachable!(),
    };
    assert_eq!(level(&[]), 1);
    assert_eq!(
        level(&[("NZBVFS_SYNC_DRY_RUN", "0"), ("NZBVFS_SYNC_APPLY", "1")]),
        2
    );
    let l3 = [
        ("NZBVFS_SYNC_DRY_RUN", "0"),
        ("NZBVFS_SYNC_APPLY", "1"),
        ("NZBVFS_SYNC_ALLOW_DISK_WRITES", "1"),
    ];
    assert_eq!(level(&l3), 3);
    let mut l4 = l3.to_vec();
    l4.push(("NZBVFS_SYNC_SWAP_TO_USENET_UNUSED", "1"));
    l4.push(("NZBVFS_SYNC_SWAP_TO_NZB", "1"));
    assert_eq!(level(&l4), 4);

    // Out-of-order settings are start-up errors.
    assert!(with(&[("NZBVFS_SYNC_APPLY", "1")]).is_err()); // dry-run still on
    assert!(with(&[("NZBVFS_SYNC_ALLOW_DISK_WRITES", "1")]).is_err());
    assert!(with(&[("NZBVFS_SYNC_SWAP_TO_DISK", "1")]).is_err());
    assert!(with(&[("NZBVFS_SYNC_DRY_RUN", "0")]).is_err()); // neither dry-run nor apply
    assert!(with(&[("NZBVFS_SYNC_TAG_DISK", "x"), ("NZBVFS_SYNC_TAG_NZB", "x")]).is_err());
    assert!(with(&[("NZBVFS_SYNC_INTERVAL_SECS", "0")]).is_err());
}

#[test]
fn this_build_never_writes_whatever_the_ladder() {
    let config = with(&[
        ("NZBVFS_SYNC_DRY_RUN", "0"),
        ("NZBVFS_SYNC_APPLY", "1"),
        ("NZBVFS_SYNC_ALLOW_DISK_WRITES", "1"),
        ("NZBVFS_SYNC_SWAP_TO_DISK", "1"),
    ])
    .unwrap();
    let SyncConfig::On(settings) = config else {
        panic!("on")
    };
    assert!(!settings.writes_enabled());
}

const STEPS: &[&str] = &["regrab", "wait", "unmonitor_disk", "monitor_nzb"];

struct Counting<'a> {
    writes: &'a Cell<u32>,
    log: Vec<String>,
}
impl StepExecutor for Counting<'_> {
    fn run(&mut self, step: &str) -> Result<(), String> {
        self.writes.set(self.writes.get() + 1);
        self.log.push(step.to_string());
        Ok(())
    }
}

#[test]
fn t6_off_mid_swap_then_on_resumes_without_a_repeated_write() {
    let catalog = Catalog::open_in_memory().unwrap();
    catalog.enable_sync_schema().unwrap();
    let id = SwapId {
        series_key: "tvdb:81189",
        season: 1,
        episode: 3,
        direction: "to_disk",
    };
    let writes = Cell::new(0);
    let mut exec = Counting {
        writes: &writes,
        log: vec![],
    };
    let now = || 100;

    // The flag goes off after two steps have run.
    let on = Cell::new(true);
    let enabled = || {
        if writes.get() >= 2 {
            on.set(false);
        }
        on.get()
    };
    let out = drive_swap(&catalog, &id, STEPS, &enabled, &mut exec, &now).unwrap();
    assert_eq!(
        out,
        DriveOutcome::Paused {
            after: "wait".into()
        }
    );
    assert_eq!(writes.get(), 2);
    assert_eq!(
        catalog.swap("tvdb:81189", 1, 3).unwrap().unwrap().step,
        "wait"
    );

    // Off: another drive does nothing at all.
    let out = drive_swap(&catalog, &id, STEPS, &enabled, &mut exec, &now).unwrap();
    assert!(matches!(out, DriveOutcome::Paused { .. }));
    assert_eq!(writes.get(), 2, "no write while the flag is off");

    // On again: resumes at the step after the recorded one.
    on.set(true);
    let always = || true;
    let out = drive_swap(&catalog, &id, STEPS, &always, &mut exec, &now).unwrap();
    assert_eq!(out, DriveOutcome::Done);
    assert_eq!(exec.log, STEPS, "every step ran exactly once, in order");
    assert_eq!(writes.get(), 4);
    let done = catalog.swap("tvdb:81189", 1, 3).unwrap().unwrap();
    assert_eq!(done.state, SwapState::Done);

    // A finished swap is not run again.
    let out = drive_swap(&catalog, &id, STEPS, &always, &mut exec, &now).unwrap();
    assert_eq!(out, DriveOutcome::Done);
    assert_eq!(writes.get(), 4);
}

#[test]
fn a_failed_step_is_recorded_and_retried_not_skipped() {
    struct FailOnce(bool);
    impl StepExecutor for FailOnce {
        fn run(&mut self, step: &str) -> Result<(), String> {
            if step == "wait" && !self.0 {
                self.0 = true;
                Err("arr unreachable".into())
            } else {
                Ok(())
            }
        }
    }
    let catalog = Catalog::open_in_memory().unwrap();
    catalog.enable_sync_schema().unwrap();
    let id = SwapId {
        series_key: "k",
        season: 1,
        episode: 1,
        direction: "to_disk",
    };
    let always = || true;
    let mut exec = FailOnce(false);
    let out = drive_swap(&catalog, &id, STEPS, &always, &mut exec, &|| 1).unwrap();
    assert!(matches!(out, DriveOutcome::Failed { ref step, .. } if step == "wait"));
    let rec = catalog.swap("k", 1, 1).unwrap().unwrap();
    assert_eq!(rec.step, "regrab");
    assert_eq!(rec.last_error.as_deref(), Some("arr unreachable"));
    let out = drive_swap(&catalog, &id, STEPS, &always, &mut exec, &|| 2).unwrap();
    assert_eq!(out, DriveOutcome::Done);
}
