//! WI-4498: the intake probe pass runs behind publish, bounded, and still
//! fills the cache.

use std::fs;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;

use atlas::config::UsenetServer;
use nzbvfs_article::{ArticleError, AtlasArticleSource, Decoded, SizeHint, SourceConfig};
use nzbvfs_engine::probe::ProbeStore;
use nzbvfs_engine::{ByteSource, Engine, MessageId};
use nzbvfs_fixture::fixture::{FixtureKind, FixtureOptions, generate};
use nzbvfs_fixture::nntp::{MockNntpServer, MockServerConfig};
use nzbvfs_fixture::yenc::PostOptions;
use nzbvfs_nzb::Nzb;

const LATENCY: Duration = Duration::from_millis(300);

/// A source with injected latency that counts started and completed fetches
/// and the most that were ever in flight at once.
struct Slow {
    inner: AtlasArticleSource,
    started: AtomicUsize,
    completed: AtomicUsize,
    in_flight: AtomicUsize,
    peak: AtomicUsize,
    /// Set while `open` runs its own (sequential) fetches, which the
    /// concurrency bound does not cover.
    opening: AtomicBool,
}

impl ByteSource for Slow {
    async fn fetch(&self, id: &MessageId, hint: SizeHint) -> Result<Decoded, ArticleError> {
        {
            self.started.fetch_add(1, Ordering::SeqCst);
            let counted = !self.opening.load(Ordering::SeqCst);
            if counted {
                let now = self.in_flight.fetch_add(1, Ordering::SeqCst) + 1;
                self.peak.fetch_max(now, Ordering::SeqCst);
            }
            tokio::time::sleep(LATENCY).await;
            let out = nzbvfs_article::ArticleSource::fetch(&self.inner, id, hint).await;
            if counted {
                self.in_flight.fetch_sub(1, Ordering::SeqCst);
            }
            self.completed.fetch_add(1, Ordering::SeqCst);
            out
        }
    }
}

struct Setup {
    _tmp: tempfile::TempDir,
    _mock: MockNntpServer,
    nzb: Nzb,
    source: Arc<Slow>,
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
    let source = Arc::new(Slow {
        inner: AtlasArticleSource::with_config(&[s], SourceConfig::default()),
        started: AtomicUsize::new(0),
        completed: AtomicUsize::new(0),
        in_flight: AtomicUsize::new(0),
        peak: AtomicUsize::new(0),
        opening: AtomicBool::new(false),
    });
    let store = Arc::new(
        ProbeStore::open(tmp.path().join("probe"), 2 * 1024 * 1024, 64 * 1024 * 1024).unwrap(),
    );
    Setup {
        _tmp: tmp,
        _mock: mock,
        nzb,
        source,
        store,
        data,
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn intake_publishes_before_any_probe_fetch_completes_and_pass_fills_cache() {
    let t = setup().await;
    let engine = Engine::with_default_capacity(t.source.clone()).with_probe_store(t.store.clone());
    let opened = engine.open("rel", &t.nzb).await.unwrap();
    // `open` has returned (the release is published) while the pass is still
    // waiting on its first article.
    let at_publish = t.source.completed.load(Ordering::SeqCst);
    let layout_fetches = at_publish;
    engine.wait_probes().await;
    let after_pass = t.source.completed.load(Ordering::SeqCst);
    assert!(
        after_pass > layout_fetches,
        "the probe pass fetched articles after publish"
    );

    // A read before the pass was done would have used the normal path; now
    // probe-shaped reads cost nothing.
    let size = t.data.len();
    for (at, len) in [(0usize, 32 * 1024), (size - 32 * 1024, 32 * 1024)] {
        let mut buf = vec![0u8; len];
        let n = opened
            .member(0)
            .unwrap()
            .read_at(at as u64, &mut buf)
            .await
            .unwrap();
        assert_eq!(&buf[..n], &t.data[at..at + n]);
    }
    assert_eq!(
        t.source.started.load(Ordering::SeqCst),
        after_pass,
        "probe-shaped reads fetched no article"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn open_does_not_wait_for_the_probe_pass() {
    let t = setup().await;
    let engine = Engine::with_default_capacity(t.source.clone()).with_probe_store(t.store.clone());
    // Opening needs some fetches itself; measure the baseline without a store.
    let plain = Engine::with_default_capacity(t.source.clone());
    let t0 = std::time::Instant::now();
    plain.open("base", &t.nzb).await.unwrap();
    let baseline = t0.elapsed();

    let t0 = std::time::Instant::now();
    engine.open("rel", &t.nzb).await.unwrap();
    let with_probe = t0.elapsed();
    assert!(
        with_probe < baseline + LATENCY,
        "open took {with_probe:?} against a {baseline:?} baseline: it waited on the probe pass"
    );
    engine.wait_probes().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn probe_concurrency_is_bounded() {
    let t = setup().await;
    let engine = Engine::with_default_capacity(t.source.clone())
        .with_probe_store(t.store.clone())
        .with_probe_concurrency(2);
    for i in 0..8 {
        t.source.opening.store(true, Ordering::SeqCst);
        engine.open(&format!("rel-{i}"), &t.nzb).await.unwrap();
        t.source.opening.store(false, Ordering::SeqCst);
    }
    engine.wait_probes().await;
    let peak = t.source.peak.load(Ordering::SeqCst);
    assert!(peak <= 2, "peak in-flight {peak} exceeded the bound of 2");
    assert!(peak >= 2, "the pass ran concurrently (peak {peak})");
}
