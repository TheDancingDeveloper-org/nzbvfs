//! WI-4531: streamed PAR2 repair of a set over the in-memory cap.
//!
//! T16: PAR2 repair in the read path (harness copied).
//!
//! A dropped article is reconstructed from the release's recovery set before
//! the read returns, the hourly budget refuses repair when it is spent, a read
//! that outruns its deadline reports `RepairPending` while the repair finishes
//! in the background, and a release with no PAR2 behaves exactly as it did
//! before repair existed. Everything runs against the in-process fixture; the
//! member bytes are compared with the source media.

use std::fs;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use atlas::config::UsenetServer;
use nzbvfs_article::{AtlasArticleSource, Decoded, MessageId, RepairSink, SizeHint, SourceConfig};
use nzbvfs_engine::{
    ByteSource, Engine, Member, NullRepairSink, ReadError, RepairPolicy, subject_name,
};
use nzbvfs_fixture::article::ArticleStore;
use nzbvfs_fixture::fixture::{ArticleRef, FixtureKind, FixtureOptions, generate};
use nzbvfs_fixture::nntp::{MockNntpServer, MockServerConfig};
use nzbvfs_fixture::yenc::PostOptions;
use nzbvfs_nzb::Nzb;

const MEDIA: &str = "Episode.S01E01.mkv";
const ARTICLE: usize = 32 * 1024;
const SLICE: u64 = 16 * 1024;
const DROPPED: usize = 3;

fn media_bytes(len: usize) -> Vec<u8> {
    (0..len)
        .map(|n| {
            let mixed = n
                .wrapping_mul(2_654_435_761)
                .rotate_left(13)
                .wrapping_add(n >> 3);
            (mixed >> 11) as u8
        })
        .collect()
}

fn server_config(port: u16) -> UsenetServer {
    let mut server = UsenetServer::new("127.0.0.1", "fixture", "fixture", port);
    server.ssl = Some(false);
    server.compress = Some(false);
    server.connections = Some(2);
    server.priority = 1;
    server
}

struct Harness {
    _tmp: tempfile::TempDir,
    data: Vec<u8>,
    nzb: Nzb,
    source: Arc<AtlasArticleSource>,
    _store: ArticleStore,
    article_ids: Vec<String>,
    /// Each posted file's name and the message-ids of its articles, in order.
    _posted: Vec<(String, Vec<String>)>,
    _server: MockNntpServer,
}

async fn harness(data: Vec<u8>, keep_parity: bool) -> Harness {
    harness_opts(
        FixtureKind::Plain,
        data,
        ARTICLE,
        SLICE,
        keep_parity,
        vec![ArticleRef::Index(DROPPED)],
        Vec::new(),
    )
    .await
}

async fn harness_opts(
    kind: FixtureKind,
    data: Vec<u8>,
    article_size: usize,
    slice_size: u64,
    keep_parity: bool,
    drop: Vec<ArticleRef>,
    corrupt: Vec<ArticleRef>,
) -> Harness {
    harness_rec(
        kind,
        data,
        article_size,
        slice_size,
        keep_parity,
        drop,
        corrupt,
        8,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
async fn harness_rec(
    kind: FixtureKind,
    data: Vec<u8>,
    article_size: usize,
    slice_size: u64,
    keep_parity: bool,
    drop: Vec<ArticleRef>,
    corrupt: Vec<ArticleRef>,
    recovery_blocks: u32,
) -> Harness {
    let tmp = tempfile::tempdir().unwrap();
    let media = tmp.path().join(MEDIA);
    fs::write(&media, &data).unwrap();
    let fixture = generate(
        &media,
        &tmp.path().join("fixture"),
        &FixtureOptions {
            kinds: vec![kind],
            post: PostOptions {
                article_size,
                ..Default::default()
            },
            slice_size,
            recovery_blocks,
            drop,
            corrupt,
            ..Default::default()
        },
    )
    .unwrap();
    let release = fixture.release(kind).unwrap();
    let article_ids: Vec<String> = release
        .posted
        .iter()
        .find(|file| file.name == MEDIA)
        .map(|file| file.articles.iter().map(|a| a.message_id.clone()).collect())
        .unwrap_or_default();
    let mut nzb = Nzb::open(&release.nzb).unwrap();
    if !keep_parity {
        nzb.files
            .retain(|file| !subject_name(&file.subject).ends_with(".par2"));
    }
    let posted: Vec<(String, Vec<String>)> = release
        .posted
        .iter()
        .map(|file| (file.name.clone(), file.message_ids().cloned().collect()))
        .collect();
    let store = fixture.store.clone();
    let server = MockNntpServer::start(fixture.store.clone(), MockServerConfig::default())
        .await
        .unwrap();
    let source = Arc::new(AtlasArticleSource::with_config(
        &[server_config(server.port())],
        SourceConfig::default(),
    ));
    Harness {
        _tmp: tmp,
        data,
        nzb,
        source,
        _store: store,
        article_ids,
        _posted: posted,
        _server: server,
    }
}

async fn read_all<S: ByteSource>(member: &Member<S>) -> Vec<u8> {
    let mut out = vec![0u8; usize::try_from(member.size()).unwrap()];
    let mut at = 0usize;
    while at < out.len() {
        let read = member.read_at(at as u64, &mut out[at..]).await.unwrap();
        assert!(read > 0, "a read inside the member must make progress");
        at += read;
    }
    out
}

struct CountingSink(Arc<AtomicUsize>);

impl RepairSink for CountingSink {
    fn store(&self, _id: &MessageId, _decoded: &Decoded) {
        self.0.fetch_add(1, Ordering::Relaxed);
    }
}

use std::sync::Mutex;

use nzbvfs_article::priority::{FetchClass, current_class};
use nzbvfs_article::{ArticleError, Presence};
use nzbvfs_engine::StreamSettings;

const BIG: usize = 6 * 1024 * 1024;

/// Streams a tight budget: 1 MiB over 16 KiB blocks, window 4.
fn tight() -> StreamSettings {
    StreamSettings {
        in_memory_cap: 1024 * 1024,
        memory_bytes: 1024 * 1024,
        fetch_window: 4,
    }
}

/// Records the class of every fetch and can fail one article for good.
struct Spy {
    inner: Arc<AtlasArticleSource>,
    seen: Mutex<Vec<(String, FetchClass)>>,
    fail: Mutex<Option<String>>,
}

impl ByteSource for Spy {
    async fn fetch(&self, id: &MessageId, hint: SizeHint) -> Result<Decoded, ArticleError> {
        self.seen
            .lock()
            .unwrap()
            .push((id.as_str().to_string(), current_class()));
        if self.fail.lock().unwrap().as_deref() == Some(id.as_str()) {
            return Err(ArticleError::Timeout);
        }
        ByteSource::fetch(self.inner.as_ref(), id, hint).await
    }

    async fn exists(&self, id: &MessageId) -> Presence {
        ByteSource::exists(self.inner.as_ref(), id).await
    }
}

fn spy(harness: &Harness) -> Arc<Spy> {
    Arc::new(Spy {
        inner: harness.source.clone(),
        seen: Mutex::new(Vec::new()),
        fail: Mutex::new(None),
    })
}

#[tokio::test]
async fn a_set_over_the_cap_is_repaired_by_streaming_within_the_budget() {
    let harness = harness(media_bytes(BIG), true).await;
    let stored = Arc::new(AtomicUsize::new(0));
    let policy = RepairPolicy::new(
        64,
        Duration::from_secs(60),
        Arc::new(CountingSink(stored.clone())),
    )
    .with_stream_settings(tight());
    let counters = policy.counters();
    let stats = policy.streamed_stats();
    let engine = Engine::with_repair(harness.source.clone(), 8, policy);
    let release = engine.open("plain", &harness.nzb).await.unwrap();

    let member = release.member(0).unwrap();
    let read = read_all(member.as_ref()).await;
    assert!(
        read == harness.data,
        "the repaired member must be byte-exact"
    );

    assert_eq!(stats.runs(), 1, "the repair streamed");
    assert_eq!(counters.snapshot().too_large, 0);
    assert_eq!(counters.snapshot().succeeded, 1);
    assert_eq!(
        stored.load(Ordering::Relaxed),
        1,
        "the repaired article is stored"
    );
    let peak = stats.peak_tracked_bytes();
    assert!(
        peak <= tight().memory_bytes,
        "tracked {peak} B over the budget"
    );
    assert!(
        peak < (BIG as u64) / 4,
        "tracked memory {peak} B must not follow the {BIG} B release"
    );
}

#[tokio::test]
async fn a_small_set_still_takes_the_in_memory_path() {
    let harness = harness(media_bytes(200 * 1024), true).await;
    let policy = RepairPolicy::new(64, Duration::from_secs(10), Arc::new(NullRepairSink))
        .with_stream_settings(StreamSettings {
            memory_bytes: 1024 * 1024,
            ..StreamSettings::default()
        });
    let stats = policy.streamed_stats();
    let engine = Engine::with_repair(harness.source.clone(), 8, policy);
    let release = engine.open("plain", &harness.nzb).await.unwrap();
    let member = release.member(0).unwrap();
    assert!(read_all(member.as_ref()).await == harness.data);
    assert_eq!(
        stats.runs(),
        0,
        "under the cap the set is repaired in memory"
    );
}

#[tokio::test]
async fn a_fetch_error_mid_stream_aborts_with_no_partial_write() {
    let harness = harness(media_bytes(BIG), true).await;
    let spy = spy(&harness);
    let stored = Arc::new(AtomicUsize::new(0));
    let policy = RepairPolicy::new(
        64,
        Duration::from_secs(60),
        Arc::new(CountingSink(stored.clone())),
    )
    .with_stream_settings(tight());
    let counters = policy.counters();
    let engine = Engine::with_repair(spy.clone(), 8, policy);
    let release = engine.open("plain", &harness.nzb).await.unwrap();
    let member = release.member(0).unwrap();

    // A transport failure on an article the repair needs, not a miss.
    *spy.fail.lock().unwrap() = Some(harness.article_ids[DROPPED + 40].clone());
    let mut buf = vec![0u8; 4096];
    let error = member
        .read_at((DROPPED * ARTICLE) as u64, &mut buf)
        .await
        .unwrap_err();
    assert!(
        matches!(&error, ReadError::Repair { .. }),
        "an aborted repair is a clean repair error, got {error:?}"
    );
    assert_eq!(stored.load(Ordering::Relaxed), 0, "nothing was written");
    assert_eq!(counters.snapshot().failed, 1);
}

#[tokio::test]
async fn a_streamed_repair_never_fetches_at_urgent_class() {
    let harness = harness(media_bytes(BIG), true).await;
    let spy = spy(&harness);
    let policy = RepairPolicy::new(64, Duration::from_secs(60), Arc::new(NullRepairSink))
        .with_stream_settings(tight());
    let engine = Engine::with_repair(spy.clone(), 8, policy);
    let release = engine.open("plain", &harness.nzb).await.unwrap();
    let member = release.member(0).unwrap();
    spy.seen.lock().unwrap().clear();
    // Read only the dropped article, so every other fetch is the repair's.
    let at = DROPPED * ARTICLE;
    let mut buf = vec![0u8; 4096];
    let read = member.read_at(at as u64, &mut buf).await.unwrap();
    assert_eq!(&buf[..read], &harness.data[at..at + read]);

    // The read's own article and the two neighbours that fix the gap are the
    // reader's; every other article of the set belongs to the stream.
    let reader: Vec<&String> = [DROPPED - 1, DROPPED, DROPPED + 1]
        .iter()
        .map(|&i| &harness.article_ids[i])
        .collect();
    let seen = spy.seen.lock().unwrap();
    let streamed: Vec<_> = seen
        .iter()
        .filter(|(id, _)| !reader.contains(&id))
        .collect();
    assert!(
        streamed.len() > 100,
        "the stream fetched the set: {}",
        streamed.len()
    );
    assert!(
        streamed
            .iter()
            .all(|(_, class)| *class != FetchClass::Urgent),
        "a streamed repair must not take urgent slots"
    );
}

fn scattered(indices: &[usize]) -> Vec<ArticleRef> {
    indices.iter().map(|&i| ArticleRef::Index(i)).collect()
}

#[tokio::test]
async fn scattered_damage_over_the_budget_is_refused_before_any_allocation() {
    let harness = harness_opts(
        FixtureKind::Plain,
        media_bytes(BIG),
        ARTICLE,
        SLICE,
        true,
        scattered(&[DROPPED, 20, 50, 90]),
        Vec::new(),
    )
    .await;
    // 8 recovery slices tracked, plus 100 KiB: less than the recovery volume
    // and the gap buffers need together.
    let settings = StreamSettings {
        in_memory_cap: 1024 * 1024,
        memory_bytes: (2 * 8 + 2 * 4 + 2 + 16) * SLICE + 100 * 1024,
        fetch_window: 4,
    };
    let stored = Arc::new(AtomicUsize::new(0));
    let policy = RepairPolicy::new(
        64,
        Duration::from_secs(60),
        Arc::new(CountingSink(stored.clone())),
    )
    .with_stream_settings(settings);
    let counters = policy.counters();
    let stats = policy.streamed_stats();
    let engine = Engine::with_repair(harness.source.clone(), 8, policy);
    let release = engine.open("plain", &harness.nzb).await.unwrap();
    let member = release.member(0).unwrap();
    let mut buf = vec![0u8; 4096];
    let error = member
        .read_at((DROPPED * ARTICLE) as u64, &mut buf)
        .await
        .unwrap_err();
    assert!(matches!(&error, ReadError::Repair { .. }), "got {error:?}");
    assert_eq!(counters.snapshot().too_large, 1, "refused as too large");
    assert_eq!(stored.load(Ordering::Relaxed), 0, "nothing was written");
    assert!(
        stats.peak_tracked_bytes() <= settings.memory_bytes,
        "tracked {} B over the {} B budget",
        stats.peak_tracked_bytes(),
        settings.memory_bytes
    );
}

#[tokio::test]
async fn damage_beyond_the_recovery_slices_fails_cleanly() {
    let harness = harness_opts(
        FixtureKind::Plain,
        media_bytes(BIG),
        ARTICLE,
        SLICE,
        true,
        scattered(&[DROPPED, 10, 20, 30, 40, 50, 60, 70, 80, 90, 100, 110]),
        Vec::new(),
    )
    .await;
    let stored = Arc::new(AtomicUsize::new(0));
    let policy = RepairPolicy::new(
        64,
        Duration::from_secs(60),
        Arc::new(CountingSink(stored.clone())),
    )
    .with_stream_settings(tight());
    let counters = policy.counters();
    let engine = Engine::with_repair(harness.source.clone(), 8, policy);
    let release = engine.open("plain", &harness.nzb).await.unwrap();
    let member = release.member(0).unwrap();
    let mut buf = vec![0u8; 4096];
    let error = member
        .read_at((DROPPED * ARTICLE) as u64, &mut buf)
        .await
        .unwrap_err();
    assert!(matches!(&error, ReadError::Repair { .. }), "got {error:?}");
    assert_eq!(stored.load(Ordering::Relaxed), 0);
    assert_eq!(counters.snapshot().failed, 1);
}

/// WI-4531 step 4: the repair an intake queues for a Degraded release runs at
/// the Background class and completes, and the damaged article is stored.
#[tokio::test]
async fn a_queued_background_repair_completes() {
    let harness = harness(media_bytes(BIG), true).await;
    let spy = spy(&harness);
    let stored = Arc::new(AtomicUsize::new(0));
    let policy = RepairPolicy::new(
        64,
        Duration::from_secs(60),
        Arc::new(CountingSink(stored.clone())),
    )
    .with_stream_settings(tight());
    let stats = policy.streamed_stats();
    let engine = Engine::with_repair(spy.clone(), 8, policy);
    let release = engine.open("plain", &harness.nzb).await.unwrap();
    spy.seen.lock().unwrap().clear();

    let done = release
        .queue_repair(0, DROPPED)
        .expect("the release has a repair session")
        .await
        .unwrap()
        .expect("the queued repair succeeds");
    assert!(done.blocks > 0);
    assert_eq!(stats.runs(), 1);
    assert_eq!(stored.load(Ordering::Relaxed), 1);
    assert_eq!(release.repair_state(), nzbvfs_engine::RepairState::Repaired);
    assert!(
        spy.seen
            .lock()
            .unwrap()
            .iter()
            .all(|(_, class)| *class != FetchClass::Urgent),
        "a queued repair never fetches urgently"
    );
    assert_eq!(nzbvfs_engine::BACKGROUND_REPAIRS, 2);
}

/// WI-4531 review: intake and `repair_streamed` apply one rule to the whole
/// set's damage. About 20 articles are missing across the set and the target
/// gap is two slices; at the smallest budget intake calls Degraded, the
/// repair must succeed, and one block of budget less both refuse.
#[tokio::test]
async fn intake_and_the_streamed_repair_agree_at_the_budget_boundary() {
    use nzbvfs_engine::Damage;
    use nzbvfs_engine::completeness::{Verdict, check_intake_for};

    // Index 20 is on the intake sample's stride, so the sample sees damage
    // and escalates to the full check.
    let mut gone = vec![DROPPED, 20];
    gone.extend((0..18).map(|n| 10 + 8 * n));
    let harness = harness_rec(
        FixtureKind::Plain,
        media_bytes(BIG),
        ARTICLE,
        SLICE,
        true,
        scattered(&gone),
        Vec::new(),
        160,
    )
    .await;
    let settings = |memory_bytes: u64| StreamSettings {
        in_memory_cap: 1024 * 1024,
        memory_bytes,
        fetch_window: 4,
    };
    let policy = |memory_bytes: u64| {
        RepairPolicy::new(64, Duration::from_secs(60), Arc::new(NullRepairSink))
            .with_stream_settings(settings(memory_bytes))
    };
    let probe = Engine::with_repair(harness.source.clone(), 8, policy(1 << 30))
        .open("plain", &harness.nzb)
        .await
        .unwrap();
    let layout = probe.layout().clone();
    let par = layout.parity.as_ref().expect("a PAR2 set");
    let mut damage = Damage::default();
    for &index in &gone {
        damage.add(SLICE, 1, layout.volumes[0].segments[index].encoded_bytes);
    }
    let largest = par
        .volumes
        .iter()
        .map(|v| v.segments.iter().map(|s| s.encoded_bytes).sum::<u64>())
        .max()
        .unwrap();
    // The smallest budget (in whole slices) that fits this damage.
    let mut memory = 0u64;
    while settings(memory)
        .plan_repair(SLICE, damage, par.usable_recovery, largest)
        .is_none()
    {
        memory += SLICE;
        assert!(memory < 1 << 28, "the damage never fits");
    }

    for (memory_bytes, fits) in [(memory, true), (memory - SLICE, false)] {
        let report = check_intake_for(
            harness.source.as_ref(),
            &layout,
            8,
            None,
            &settings(memory_bytes),
        )
        .await;
        assert_eq!(
            matches!(report.verdict, Verdict::Degraded { .. }),
            fits,
            "intake at {memory_bytes} B: {:?}",
            report.verdict
        );
        let engine = Engine::with_repair(harness.source.clone(), 8, policy(memory_bytes));
        let release = engine.open("plain", &harness.nzb).await.unwrap();
        let result = release
            .queue_repair(0, DROPPED)
            .expect("the release has a repair session")
            .await
            .unwrap();
        match (fits, result) {
            (true, Ok(done)) => assert!(done.blocks > 0),
            (false, Err(nzbvfs_engine::RepairFailure::TooLarge)) => {}
            (fits, other) => panic!("fits={fits}: repair gave {:?}", other.map(|d| d.blocks)),
        }
    }
}
