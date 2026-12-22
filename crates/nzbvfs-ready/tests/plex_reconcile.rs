//! Plex reconcile (WI-5923): published folders Plex lacks are queued into the
//! refresh queue, known ones skipped, the per-pass cap holds, Plex errors are
//! logged and never panic. A fake Plex library, a recording sender and a
//! manual clock; no test sleeps.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use nzbvfs_ready::plex_reconcile::{
    PlexLibrary, PlexPage, ReconcileConfig, Reconciler, parse_page,
};
use nzbvfs_ready::plex_refresh::{Clock, PlexConfig, PlexSender, RefreshQueue, parse_sections};

const PREFIX: &str = "/mnt/nzbvfs-ready/ready";

#[derive(Default)]
struct Manual(Mutex<Duration>);

impl Clock for Manual {
    fn now(&self) -> Duration {
        *self.0.lock().unwrap()
    }
}

#[derive(Default)]
struct Sent(Mutex<Vec<(u64, String)>>);

impl PlexSender for Sent {
    fn refresh(&self, section: u64, plex_path: &str) -> Result<(), String> {
        self.0
            .lock()
            .unwrap()
            .push((section, plex_path.to_string()));
        Ok(())
    }
}

/// Plex's library: per section, the paths it reports; `None` is an error.
#[derive(Default)]
struct FakePlex {
    sections: Mutex<BTreeMap<u64, Option<Vec<String>>>>,
    requests: Mutex<Vec<(u64, usize, usize)>>,
}

impl PlexLibrary for FakePlex {
    fn page(&self, section: u64, start: usize, size: usize) -> Result<PlexPage, String> {
        self.requests.lock().unwrap().push((section, start, size));
        let sections = self.sections.lock().unwrap();
        let Some(Some(items)) = sections.get(&section) else {
            return Err("Plex answered HTTP 500".into());
        };
        let paths: Vec<String> = items.iter().skip(start).take(size).cloned().collect();
        Ok(PlexPage {
            size: paths.len(),
            paths,
            total: items.len(),
        })
    }
}

fn config() -> PlexConfig {
    PlexConfig {
        base_url: "http://plex".into(),
        token: "t".into(),
        sections: parse_sections("Movies=13,TV=14").unwrap(),
        path_prefix: PREFIX.into(),
        delay: Duration::ZERO,
        debounce: Duration::ZERO,
        retry_delay: Duration::from_secs(60),
        max_attempts: 3,
        timeout: Duration::from_secs(5),
    }
}

struct Rig {
    plex: Arc<FakePlex>,
    sent: Arc<Sent>,
    queue: Arc<RefreshQueue>,
    reconciler: Reconciler,
}

fn rig(batch: usize, page: usize) -> Rig {
    let plex = Arc::new(FakePlex::default());
    let sent = Arc::new(Sent::default());
    let queue = Arc::new(RefreshQueue::new(
        config(),
        Arc::new(Manual::default()),
        sent.clone(),
    ));
    let settings = ReconcileConfig {
        batch,
        page,
        ..ReconcileConfig::default()
    };
    let reconciler = Reconciler::new(config(), settings, plex.clone(), queue.clone());
    Rig {
        plex,
        sent,
        queue,
        reconciler,
    }
}

fn movie(title: &str) -> String {
    format!("/Movies/{title}/{title}.mkv")
}

fn plex_movie(title: &str) -> String {
    format!("{PREFIX}/Movies/{title}/{title}.mkv")
}

async fn drain(rig: &Rig) -> Vec<(u64, String)> {
    rig.queue.run_due().await;
    let mut sent = rig.sent.0.lock().unwrap().clone();
    sent.sort();
    sent
}

#[tokio::test]
async fn unknown_folders_are_queued_and_known_ones_skipped() {
    let rig = rig(100, 200);
    rig.plex.sections.lock().unwrap().insert(
        13,
        Some(vec![plex_movie("Heat (1995)"), plex_movie("Dune (2021)")]),
    );
    rig.plex
        .sections
        .lock()
        .unwrap()
        .insert(14, Some(vec![format!("{PREFIX}/TV/Severance")]));
    let report = rig.reconciler.reconcile([
        movie("Heat (1995)"),
        movie("Dune (2021)"),
        movie("Alien (1979)"),
        "/TV/Severance/Season 01/e1.mkv".into(),
        "/TV/Andor/Season 01/e1.mkv".into(),
        "/TV/Andor/Season 01/e2.mkv".into(),
        "/Other/Thing/x.mkv".into(),
    ]);
    assert_eq!(
        (
            report.published,
            report.known,
            report.queued,
            report.backlog
        ),
        (5, 3, 2, 0)
    );
    assert_eq!(rig.queue.len(), 2);
    assert_eq!(
        drain(&rig).await,
        vec![
            (13, format!("{PREFIX}/Movies/Alien (1979)")),
            (14, format!("{PREFIX}/TV/Andor")),
        ]
    );
}

#[tokio::test]
async fn the_batch_cap_holds_and_the_rest_waits_for_later_passes() {
    let rig = rig(3, 200);
    rig.plex.sections.lock().unwrap().insert(13, Some(vec![]));
    let titles: Vec<String> = (0..8).map(|n| format!("Film {n}")).collect();
    let published: Vec<String> = titles.iter().map(|t| movie(t)).collect();

    let first = rig.reconciler.reconcile(published.clone());
    assert_eq!((first.queued, first.backlog), (3, 5));
    assert_eq!(rig.queue.len(), 3);

    // Nothing reached Plex yet and the first batch was tried, so the next pass
    // takes fresh folders rather than the same three again.
    let second = rig.reconciler.reconcile(published.clone());
    assert_eq!((second.queued, second.backlog), (3, 5));
    assert_eq!(rig.queue.len(), 6);
    let third = rig.reconciler.reconcile(published);
    assert_eq!((third.queued, third.backlog), (3, 5));
    assert_eq!(rig.queue.len(), 8);
}

#[tokio::test]
async fn plex_listing_is_paged() {
    let rig = rig(100, 2);
    let titles: Vec<String> = (0..5).map(|n| format!("Film {n}")).collect();
    rig.plex
        .sections
        .lock()
        .unwrap()
        .insert(13, Some(titles.iter().map(|t| plex_movie(t)).collect()));
    let mut published: Vec<String> = titles.iter().map(|t| movie(t)).collect();
    published.push(movie("Missing"));
    let report = rig.reconciler.reconcile(published);
    assert_eq!((report.known, report.queued), (5, 1));
    let requests = rig.plex.requests.lock().unwrap().clone();
    assert_eq!(requests, vec![(13, 0, 2), (13, 2, 2), (13, 4, 2)]);
}

#[tokio::test]
async fn a_plex_error_queues_nothing_for_that_section_and_does_not_panic() {
    let rig = rig(100, 200);
    rig.plex.sections.lock().unwrap().insert(13, None);
    rig.plex.sections.lock().unwrap().insert(14, Some(vec![]));
    let report = rig
        .reconciler
        .reconcile([movie("Heat (1995)"), "/TV/Andor/Season 01/e1.mkv".into()]);
    assert_eq!(report.failed_sections, 1);
    // The failed Movies section is not treated as "Plex knows nothing".
    assert_eq!((report.published, report.queued), (1, 1));
    assert_eq!(drain(&rig).await, vec![(14, format!("{PREFIX}/TV/Andor"))]);
}

#[tokio::test]
async fn a_folder_plex_never_adds_does_not_starve_fresh_ones() {
    let rig = rig(1, 200);
    rig.plex.sections.lock().unwrap().insert(13, Some(vec![]));
    let a = movie("A Stuck");
    let first = rig.reconciler.reconcile([a.clone()]);
    assert_eq!(first.queued, 1);
    // Plex still lacks A; a new folder B sorts after it by name but goes first.
    rig.reconciler.reconcile([a, movie("B Fresh")]);
    let sent = drain(&rig).await;
    assert!(
        sent.contains(&(13, format!("{PREFIX}/Movies/B Fresh"))),
        "{sent:?}"
    );
}

#[tokio::test]
async fn a_folder_plex_never_adds_is_given_up_after_the_pass_limit() {
    let rig = rig(1, 200);
    rig.plex.sections.lock().unwrap().insert(13, Some(vec![]));
    let stuck = movie("A Stuck");
    for _ in 0..3 {
        let report = rig.reconciler.reconcile([stuck.clone()]);
        assert_eq!(report.queued, 1);
    }
    let report = rig.reconciler.reconcile([stuck.clone()]);
    assert_eq!((report.queued, report.given_up, report.backlog), (0, 1, 0));
}

#[test]
fn parses_movie_files_and_show_locations() {
    let page = parse_page(
        r#"{"MediaContainer":{"size":2,"totalSize":7,"Metadata":[
            {"Media":[{"Part":[{"file":"/p/Movies/Heat (1995)/Heat.mkv"}]}]},
            {"Location":[{"path":"/p/TV/Andor"}]}]}}"#,
    )
    .unwrap();
    assert_eq!(
        page,
        PlexPage {
            paths: vec![
                "/p/Movies/Heat (1995)/Heat.mkv".into(),
                "/p/TV/Andor".into()
            ],
            size: 2,
            total: 7,
        }
    );
    assert!(parse_page("<xml/>").is_err());
}
