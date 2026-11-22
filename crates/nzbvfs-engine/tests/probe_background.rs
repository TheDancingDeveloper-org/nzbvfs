//! WI-4498: the intake probe pass runs behind publish, bounded, and still
//! fills the cache.
//!
//! Ordering is proven with a gate on the fake source, not with timing: every
//! fetch made by a spawned probe task parks on the gate until the test opens
//! it. Fetches made by the test's own task (`open`, foreground reads) run
//! inside [`FOREGROUND`] and bypass the gate, so a test can hold the pass
//! mid-flight and still read through the normal path.

use std::fs;
use std::future::Future;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use atlas::config::UsenetServer;
use nzbvfs_article::{ArticleError, AtlasArticleSource, Decoded, SizeHint, SourceConfig};
use nzbvfs_engine::probe::{ProbeStore, Range};
use nzbvfs_engine::{ByteSource, Engine, MessageId};
use nzbvfs_fixture::fixture::{FixtureKind, FixtureOptions, generate};
use nzbvfs_fixture::nntp::{MockNntpServer, MockServerConfig};
use nzbvfs_fixture::yenc::PostOptions;
use nzbvfs_nzb::Nzb;
use tokio::sync::Semaphore;

tokio::task_local! {
    /// Set for work the test itself drives; spawned probe tasks do not
    /// inherit it, which is how the source tells the two apart.
    static FOREGROUND: bool;
}

fn foreground() -> bool {
    FOREGROUND.try_with(|f| *f).unwrap_or(false)
}

/// Run `work` as foreground (ungated) work.
async fn fg<T>(work: impl Future<Output = T>) -> T {
    FOREGROUND.scope(true, work).await
}

/// Bumps a counter when dropped before being disarmed: a fetch that was
/// aborted (cancel, shutdown) rather than finished.
struct Abandon<'a> {
    counter: &'a AtomicUsize,
    armed: bool,
}

impl Drop for Abandon<'_> {
    fn drop(&mut self) {
        if self.armed {
            self.counter.fetch_add(1, Ordering::SeqCst);
        }
    }
}

/// A gated source that counts foreground and probe-pass fetches separately.
struct Gated {
    inner: AtlasArticleSource,
    /// Closed (zero permits) until [`Gated::open_gate`].
    gate: Semaphore,
    fg_started: AtomicUsize,
    fg_completed: AtomicUsize,
    /// Probe-pass fetches that reached the gate (ever).
    parked: AtomicUsize,
    probe_completed: AtomicUsize,
    /// Probe-pass fetches dropped before finishing.
    abandoned: AtomicUsize,
    /// Probe-pass fetches past the gate and not yet finished, and the most
    /// that were ever in that state at once.
    in_flight: AtomicUsize,
    peak: AtomicUsize,
}

impl Gated {
    fn open_gate(&self) {
        self.gate.add_permits(1 << 20);
    }

    fn all_fetches_started(&self) -> usize {
        self.fg_started.load(Ordering::SeqCst) + self.parked.load(Ordering::SeqCst)
    }
}

impl ByteSource for Gated {
    async fn fetch(&self, id: &MessageId, hint: SizeHint) -> Result<Decoded, ArticleError> {
        if foreground() {
            self.fg_started.fetch_add(1, Ordering::SeqCst);
            let out = nzbvfs_article::ArticleSource::fetch(&self.inner, id, hint).await;
            self.fg_completed.fetch_add(1, Ordering::SeqCst);
            return out;
        }
        let mut abandon = Abandon {
            counter: &self.abandoned,
            armed: true,
        };
        self.parked.fetch_add(1, Ordering::SeqCst);
        match self.gate.acquire().await {
            Ok(permit) => drop(permit),
            Err(_) => return Err(ArticleError::Timeout),
        }
        let now = self.in_flight.fetch_add(1, Ordering::SeqCst) + 1;
        self.peak.fetch_max(now, Ordering::SeqCst);
        // Widen the overlap window so the concurrency bound is observable.
        tokio::time::sleep(Duration::from_millis(10)).await;
        let out = nzbvfs_article::ArticleSource::fetch(&self.inner, id, hint).await;
        self.in_flight.fetch_sub(1, Ordering::SeqCst);
        self.probe_completed.fetch_add(1, Ordering::SeqCst);
        abandon.armed = false;
        out
    }
}

/// Poll `cond` until it holds. The deadline only turns a hang into a
/// failure; no assertion depends on how long this took.
async fn wait_until(what: &str, cond: impl Fn() -> bool) {
    for _ in 0..6000 {
        if cond() {
            return;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    panic!("timed out waiting for: {what}");
}

/// Let other tasks run a while, so "nothing happened" is a settled state.
async fn settle() {
    for _ in 0..50 {
        tokio::task::yield_now().await;
    }
    tokio::time::sleep(Duration::from_millis(50)).await;
}

struct Setup {
    tmp: tempfile::TempDir,
    _mock: MockNntpServer,
    nzb: Nzb,
    source: Arc<Gated>,
    store: Arc<ProbeStore>,
    data: Vec<u8>,
}

async fn setup() -> Setup {
    let data: Vec<u8> = (0..600 * 1024u32).map(|i| (i % 251) as u8).collect();
    let tmp = tempfile::tempdir().unwrap();
    let media = tmp.path().join("Episode.S01E01.mkv");
    fs::write(&media, &data).unwrap();
    let fixture = generate(
        &media,
        &tmp.path().join("fixture"),
        &FixtureOptions {
            kinds: vec![FixtureKind::Plain],
            post: PostOptions {
                article_size: 48 * 1024,
                ..Default::default()
            },
            ..Default::default()
        },
    )
    .unwrap();
    let release = fixture.release(FixtureKind::Plain).unwrap();
    let nzb = Nzb::open(&release.nzb).unwrap();
    let mock = MockNntpServer::start(fixture.store.clone(), MockServerConfig::default())
        .await
        .unwrap();
    let mut s = UsenetServer::new("127.0.0.1", "fixture", "fixture", mock.port());
    s.ssl = Some(false);
    s.compress = Some(false);
    s.connections = Some(16);
    s.priority = 1;
    let source = Arc::new(Gated {
        inner: AtlasArticleSource::with_config(&[s], SourceConfig::default()),
        gate: Semaphore::new(0),
        fg_started: AtomicUsize::new(0),
        fg_completed: AtomicUsize::new(0),
        parked: AtomicUsize::new(0),
        probe_completed: AtomicUsize::new(0),
        abandoned: AtomicUsize::new(0),
        in_flight: AtomicUsize::new(0),
        peak: AtomicUsize::new(0),
    });
    let store = Arc::new(
        ProbeStore::open(tmp.path().join("probe"), 2 * 1024 * 1024, 64 * 1024 * 1024).unwrap(),
    );
    Setup {
        tmp,
        _mock: mock,
        nzb,
        source,
        store,
        data,
    }
}

/// Read `len` bytes at `at` of member 0 through the normal (foreground) path
/// and check them against the source data.
async fn read_and_check(
    opened: &nzbvfs_engine::Release<Gated>,
    data: &[u8],
    at: usize,
    len: usize,
) {
    let mut buf = vec![0u8; len];
    let n = fg(opened.member(0).unwrap().read_at(at as u64, &mut buf))
        .await
        .unwrap();
    assert_eq!(n, len, "short read at {at}");
    assert_eq!(&buf[..n], &data[at..at + n], "bytes at {at}");
}

/// The head, the tail and an index-shaped read in the middle of the head.
fn probe_shaped(size: usize) -> [(usize, usize); 3] {
    [
        (0, 32 * 1024),
        (size - 32 * 1024, 32 * 1024),
        (100_000, 4096),
    ]
}

fn probe_dir_files(t: &Setup) -> Vec<String> {
    let mut names: Vec<String> = fs::read_dir(t.tmp.path().join("probe"))
        .unwrap()
        .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
        .collect();
    names.sort();
    names
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn intake_publishes_before_any_probe_fetch_and_pass_fills_cache() {
    // Layout-only baseline: what `open` itself fetches, with no probe store.
    let base = setup().await;
    let plain = Engine::with_default_capacity(base.source.clone());
    fg(plain.open("base", &base.nzb)).await.unwrap();
    let layout_fetches = base.source.fg_started.load(Ordering::SeqCst);
    assert!(layout_fetches > 0, "open fetches some articles itself");

    let t = setup().await;
    let engine = Engine::with_default_capacity(t.source.clone()).with_probe_store(t.store.clone());
    // The gate is closed: the pass cannot have fetched anything when `open`
    // returns, so the release is published ahead of it by construction.
    let opened = fg(engine.open("rel", &t.nzb)).await.unwrap();
    assert!(engine.is_open("rel"), "published");
    assert_eq!(
        t.source.fg_started.load(Ordering::SeqCst),
        layout_fetches,
        "open fetched exactly what a store-less open does"
    );
    assert_eq!(t.source.probe_completed.load(Ordering::SeqCst), 0);
    // The pass is live, just parked on its first article.
    wait_until("the pass reaches its first fetch", || {
        t.source.parked.load(Ordering::SeqCst) >= 1
    })
    .await;
    assert_eq!(t.source.probe_completed.load(Ordering::SeqCst), 0);
    assert_eq!(t.store.members(), 0, "nothing stored before the pass runs");

    t.source.open_gate();
    engine.wait_probes().await;
    assert!(t.source.probe_completed.load(Ordering::SeqCst) > 0);
    assert_eq!(t.store.members(), 1, "the pass stored the member");

    // Probe-shaped reads after intake cost zero article fetches.
    let before = t.source.all_fetches_started();
    for (at, len) in probe_shaped(t.data.len()) {
        read_and_check(&opened, &t.data, at, len).await;
    }
    assert_eq!(
        t.source.all_fetches_started(),
        before,
        "probe-shaped reads fetched no article"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn reads_during_the_pass_take_the_normal_path_and_match() {
    let t = setup().await;
    let engine = Engine::with_default_capacity(t.source.clone()).with_probe_store(t.store.clone());
    let opened = fg(engine.open("rel", &t.nzb)).await.unwrap();
    wait_until("the pass is mid-flight", || {
        t.source.parked.load(Ordering::SeqCst) >= 1
    })
    .await;

    // The pass is held; nothing is stored, so these go to the articles.
    let before = t.source.fg_completed.load(Ordering::SeqCst);
    for (at, len) in probe_shaped(t.data.len()) {
        read_and_check(&opened, &t.data, at, len).await;
    }
    assert!(
        t.source.fg_completed.load(Ordering::SeqCst) > before,
        "reads during the pass fetched articles"
    );
    assert_eq!(t.store.members(), 0, "still nothing stored");
    assert_eq!(t.source.probe_completed.load(Ordering::SeqCst), 0);

    // Finish the pass; the same reads are now free and still correct.
    t.source.open_gate();
    engine.wait_probes().await;
    assert_eq!(t.store.members(), 1);
    let before = t.source.all_fetches_started();
    for (at, len) in probe_shaped(t.data.len()) {
        read_and_check(&opened, &t.data, at, len).await;
    }
    assert_eq!(
        t.source.all_fetches_started(),
        before,
        "zero fetches after the pass"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn open_returns_for_every_release_while_the_probe_pass_is_blocked() {
    let t = setup().await;
    let engine = Engine::with_default_capacity(t.source.clone())
        .with_probe_store(t.store.clone())
        .with_probe_concurrency(2);
    // With the gate closed no pass can finish, so every `open` returning
    // proves none of them waits on its pass.
    let mut releases = Vec::new();
    for i in 0..4 {
        releases.push(fg(engine.open(&format!("rel-{i}"), &t.nzb)).await.unwrap());
    }
    assert_eq!(t.source.probe_completed.load(Ordering::SeqCst), 0);
    assert_eq!(t.store.members(), 0);
    for i in 0..4 {
        assert!(engine.is_open(&format!("rel-{i}")));
    }
    t.source.open_gate();
    engine.wait_probes().await;
    assert_eq!(t.store.members(), 4, "every pass ran once released");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn probe_concurrency_is_bounded() {
    let t = setup().await;
    let engine = Engine::with_default_capacity(t.source.clone())
        .with_probe_store(t.store.clone())
        .with_probe_concurrency(2);
    // `open` runs as foreground work, so every probe fetch is counted: no
    // shared flag is flipped around it.
    for i in 0..8 {
        fg(engine.open(&format!("rel-{i}"), &t.nzb)).await.unwrap();
    }
    // Held at the gate: two members get their first fetch in, the other six
    // wait for a permit.
    wait_until("two members reach the gate", || {
        t.source.parked.load(Ordering::SeqCst) >= 2
    })
    .await;
    settle().await;
    assert_eq!(
        t.source.parked.load(Ordering::SeqCst),
        2,
        "no third member started while two hold the permits"
    );
    t.source.open_gate();
    engine.wait_probes().await;
    assert_eq!(t.store.members(), 8, "all eight members probed");
    let peak = t.source.peak.load(Ordering::SeqCst);
    assert!(peak <= 2, "peak in-flight {peak} exceeded the bound of 2");
    assert!(peak >= 2, "the pass ran concurrently (peak {peak})");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cancel_probes_aborts_in_flight_passes_and_stores_nothing() {
    let t = setup().await;
    let engine = Engine::with_default_capacity(t.source.clone()).with_probe_store(t.store.clone());
    let opened = fg(engine.open("rel", &t.nzb)).await.unwrap();
    wait_until("the pass is mid-flight", || {
        t.source.parked.load(Ordering::SeqCst) >= 1
    })
    .await;

    engine.cancel_probes();
    tokio::time::timeout(Duration::from_secs(30), engine.wait_probes())
        .await
        .expect("wait_probes returns after cancel");
    wait_until("the parked fetch is dropped", || {
        t.source.abandoned.load(Ordering::SeqCst) >= t.source.parked.load(Ordering::SeqCst)
    })
    .await;

    // Releasing the gate now must not revive anything.
    t.source.open_gate();
    settle().await;
    assert_eq!(t.source.probe_completed.load(Ordering::SeqCst), 0);
    assert_eq!(t.store.members(), 0, "no entry from a cancelled pass");
    assert!(
        probe_dir_files(&t).is_empty(),
        "no partial or temp file left"
    );

    // The member just keeps reading articles, correctly.
    for (at, len) in probe_shaped(t.data.len()) {
        read_and_check(&opened, &t.data, at, len).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn dropping_the_engine_aborts_in_flight_passes() {
    let t = setup().await;
    let engine = Engine::with_default_capacity(t.source.clone()).with_probe_store(t.store.clone());
    let opened = fg(engine.open("rel", &t.nzb)).await.unwrap();
    wait_until("the pass is mid-flight", || {
        t.source.parked.load(Ordering::SeqCst) >= 1
    })
    .await;

    drop(engine);
    wait_until("Drop aborts the pass", || {
        t.source.abandoned.load(Ordering::SeqCst) >= t.source.parked.load(Ordering::SeqCst)
    })
    .await;
    t.source.open_gate();
    settle().await;
    assert_eq!(t.source.probe_completed.load(Ordering::SeqCst), 0);
    assert_eq!(t.store.members(), 0, "no entry from an aborted pass");
    assert!(probe_dir_files(&t).is_empty());
    read_and_check(&opened, &t.data, 0, 32 * 1024).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn eviction_mid_pass_is_harmless() {
    let t = setup().await;
    // Room for one open member: the second release evicts the first.
    let engine = Engine::new(t.source.clone(), 1).with_probe_store(t.store.clone());
    let first = fg(engine.open("rel-a", &t.nzb)).await.unwrap();
    wait_until("the first pass is mid-flight", || {
        t.source.parked.load(Ordering::SeqCst) >= 1
    })
    .await;
    let second = fg(engine.open("rel-b", &t.nzb)).await.unwrap();
    assert!(
        !engine.is_open("rel-a"),
        "rel-a was evicted from the engine cache"
    );
    assert!(engine.is_open("rel-b"));

    // Both passes finish: the evicted member's task keeps its own handles, so
    // nothing panics and wait_probes returns.
    t.source.open_gate();
    tokio::time::timeout(Duration::from_secs(60), engine.wait_probes())
        .await
        .expect("wait_probes returns");
    assert_eq!(
        t.source.abandoned.load(Ordering::SeqCst),
        0,
        "no pass was cut short"
    );

    // Whatever the store holds is whole and correct: reads through either
    // release's member match the source and cost no fetch.
    assert_eq!(t.store.members(), 2);
    let before = t.source.all_fetches_started();
    for release in [&first, &second] {
        for (at, len) in probe_shaped(t.data.len()) {
            read_and_check(release, &t.data, at, len).await;
        }
    }
    assert_eq!(t.source.all_fetches_started(), before);
    assert!(probe_dir_files(&t).iter().all(|f| f.ends_with(".probe")));
}

#[test]
fn reopen_discards_torn_files() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path().join("probe");
    {
        let store = ProbeStore::open(&dir, 1 << 20, 1 << 30).unwrap();
        let bytes: Vec<u8> = (0..100u32).map(|n| n as u8).collect();
        store
            .put("good", vec![(Range { start: 0, len: 100 }, bytes)])
            .unwrap();
    }
    // A write cut off before its rename leaves a `.tmp`; a half-written
    // record under a final name is shorter than its own index says.
    fs::write(dir.join("cut.tmp"), b"NZBVPRB1 partial").unwrap();
    let mut torn = b"NZBVPRB1".to_vec();
    torn.extend_from_slice(&1u32.to_le_bytes());
    torn.extend_from_slice(&0u64.to_le_bytes());
    torn.extend_from_slice(&100u64.to_le_bytes());
    torn.extend_from_slice(&[7u8; 10]);
    fs::write(dir.join("torn.probe"), torn).unwrap();

    let store = ProbeStore::open(&dir, 1 << 20, 1 << 30).unwrap();
    assert_eq!(store.members(), 1, "only the whole record is loaded");
    assert!(store.has("good") && !store.has("torn"));
    assert!(!dir.join("cut.tmp").exists() && !dir.join("torn.probe").exists());
    let mut buf = [0u8; 4];
    assert!(store.read("good", 10, &mut buf));
    assert_eq!(buf, [10, 11, 12, 13]);
}
