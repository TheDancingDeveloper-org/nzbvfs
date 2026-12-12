//! T16: PAR2 repair in the read path.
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
use nzbvfs_cache::{CacheConfig, SegmentCache};
use nzbvfs_engine::{
    ByteSource, Engine, Member, NullRepairSink, ReadError, RepairPolicy, RepairState, subject_name,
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
    store: ArticleStore,
    article_ids: Vec<String>,
    /// Each posted file's name and the message-ids of its articles, in order.
    posted: Vec<(String, Vec<String>)>,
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
            recovery_blocks: 8,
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
        store,
        article_ids,
        posted,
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

#[tokio::test]
async fn a_dropped_article_is_repaired_from_par2() {
    let data = media_bytes(200 * 1024);
    let harness = harness(data.clone(), true).await;
    let policy = RepairPolicy::new(64, Duration::from_secs(10), Arc::new(NullRepairSink));
    let counters = policy.counters();
    let engine = Engine::with_repair(harness.source.clone(), 8, policy);
    let release = engine.open("plain", &harness.nzb).await.unwrap();

    let member = release.member(0).unwrap();
    let read = read_all(member.as_ref()).await;
    assert_eq!(read, harness.data, "the repaired member must be byte-exact");

    let metrics = counters.snapshot();
    assert_eq!(metrics.succeeded, 1, "one repair produced the article");
    assert!(metrics.blocks >= 1, "the repair reconstructed whole blocks");
}

#[tokio::test]
async fn a_release_without_par2_still_fails_the_read() {
    let data = media_bytes(200 * 1024);
    let harness = harness(data, false).await;
    let policy = RepairPolicy::new(64, Duration::from_secs(10), Arc::new(NullRepairSink));
    let engine = Engine::with_repair(harness.source.clone(), 8, policy);
    let release = engine.open("plain", &harness.nzb).await.unwrap();

    let member = release.member(0).unwrap();
    let mut buf = vec![0u8; 4096];
    let offset = (DROPPED * ARTICLE) as u64;
    let error = member.read_at(offset, &mut buf).await.unwrap_err();
    assert!(
        matches!(
            error,
            ReadError::Article(nzbvfs_engine::ArticleError::Missing { .. })
        ),
        "without parity the miss is still a miss, got {error:?}"
    );
}

#[tokio::test]
async fn the_hourly_budget_refuses_a_repair_it_cannot_afford() {
    let data = media_bytes(200 * 1024);
    let harness = harness(data, true).await;
    // The gap spans two 16 KiB slices, so a one-block budget cannot cover it.
    let policy = RepairPolicy::new(1, Duration::from_secs(10), Arc::new(NullRepairSink));
    let counters = policy.counters();
    let engine = Engine::with_repair(harness.source.clone(), 8, policy);
    let release = engine.open("plain", &harness.nzb).await.unwrap();

    let member = release.member(0).unwrap();
    let mut buf = vec![0u8; 4096];
    let offset = (DROPPED * ARTICLE) as u64;
    let error = member.read_at(offset, &mut buf).await.unwrap_err();
    assert!(
        matches!(&error, ReadError::Repair { detail } if detail.contains("budget")),
        "the budget is a hard refusal, got {error:?}"
    );
    assert_eq!(counters.snapshot().budget_denied, 1);
}

#[tokio::test]
async fn a_read_that_outruns_its_deadline_reports_pending_then_repairs() {
    let data = media_bytes(200 * 1024);
    let harness = harness(data, true).await;
    let stored = Arc::new(AtomicUsize::new(0));
    let sink = Arc::new(CountingSink(stored.clone()));
    let policy = RepairPolicy::new(64, Duration::from_micros(1), sink);
    let counters = policy.counters();
    let engine = Engine::with_repair(harness.source.clone(), 8, policy);
    let release = engine.open("plain", &harness.nzb).await.unwrap();

    let member = release.member(0).unwrap();
    let mut buf = vec![0u8; 4096];
    let offset = (DROPPED * ARTICLE) as u64;
    let error = member.read_at(offset, &mut buf).await.unwrap_err();
    assert!(
        matches!(error, ReadError::RepairPending { .. }),
        "the read gives up at the deadline, got {error:?}"
    );
    assert!(counters.snapshot().deadline_exceeded >= 1);

    for _ in 0..200 {
        if stored.load(Ordering::Relaxed) > 0 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    assert_eq!(
        stored.load(Ordering::Relaxed),
        1,
        "the repair finished in the background"
    );
    assert_eq!(counters.snapshot().succeeded, 1);
}

#[tokio::test]
async fn a_middle_volume_of_a_rar_set_is_repaired_with_set_wide_slices() {
    let data = media_bytes(200 * 1024);
    // Three RAR volumes of ~66 KiB each are three 32 KiB articles apiece: the
    // second article of the second volume is article 4 in posting order, and
    // it is not the article the open probes read.
    let harness = harness_opts(
        FixtureKind::Rar5,
        data.clone(),
        ARTICLE,
        SLICE,
        true,
        Vec::new(),
        Vec::new(),
    )
    .await;
    // Drop the middle article of the second volume, chosen from the fixture
    // rather than guessed, so the test still targets the second volume if the
    // fixture's volume size changes.
    let (name, articles) = harness
        .posted
        .iter()
        .find(|(name, _)| name.contains(".part2.rar"))
        .expect("the RAR5 fixture posts a second volume");
    assert!(
        articles.len() >= 3,
        "{name} has {} articles",
        articles.len()
    );
    let dropped = articles[articles.len() / 2].clone();
    assert!(harness.store.remove(&dropped).is_some(), "drop {dropped}");

    let policy = RepairPolicy::new(64, Duration::from_secs(10), Arc::new(NullRepairSink));
    let counters = policy.counters();
    let engine = Engine::with_repair(harness.source.clone(), 8, policy);
    let release = engine.open("rar5", &harness.nzb).await.unwrap();
    assert!(
        release.layout().parity.is_some(),
        "the set is discovered at open"
    );

    let member = release.member(0).unwrap();
    let read = read_all(member.as_ref()).await;
    assert_eq!(
        read, harness.data,
        "the repaired RAR set must be byte-exact"
    );
    assert_eq!(counters.snapshot().succeeded, 1);
}

#[tokio::test]
async fn a_corrupt_article_is_repaired_like_a_missing_one() {
    let data = media_bytes(200 * 1024);
    let harness = harness_opts(
        FixtureKind::Plain,
        data,
        ARTICLE,
        SLICE,
        true,
        Vec::new(),
        vec![ArticleRef::Index(DROPPED)],
    )
    .await;
    let policy = RepairPolicy::new(64, Duration::from_secs(10), Arc::new(NullRepairSink));
    let engine = Engine::with_repair(harness.source.clone(), 8, policy);
    let release = engine.open("plain", &harness.nzb).await.unwrap();

    let member = release.member(0).unwrap();
    let read = read_all(member.as_ref()).await;
    assert_eq!(read, harness.data, "a CRC mismatch is repaired, not served");
}

#[tokio::test]
async fn the_parity_layout_round_trips_through_json() {
    let data = media_bytes(64 * 1024);
    let harness = harness_opts(
        FixtureKind::Plain,
        data,
        ARTICLE,
        SLICE,
        true,
        Vec::new(),
        Vec::new(),
    )
    .await;
    let policy = RepairPolicy::new(64, Duration::from_secs(10), Arc::new(NullRepairSink));
    let engine = Engine::with_repair(harness.source.clone(), 8, policy);
    let release = engine.open("plain", &harness.nzb).await.unwrap();
    let layout = release.layout();
    assert!(
        layout.parity.is_some(),
        "the recovery set is stored in the layout"
    );

    let json = layout.to_json().unwrap();
    let reopened = nzbvfs_engine::Layout::from_json(&json).unwrap();
    assert_eq!(&reopened, layout);
    assert!(reopened.parity.is_some());
}
#[tokio::test]
async fn a_repaired_article_is_written_to_the_segment_cache() {
    let data = media_bytes(200 * 1024);
    let harness = harness_opts(
        FixtureKind::Plain,
        data.clone(),
        ARTICLE,
        SLICE,
        true,
        vec![ArticleRef::Index(DROPPED)],
        Vec::new(),
    )
    .await;
    let id = harness.article_ids[DROPPED].clone();
    let cache = Arc::new(
        SegmentCache::open(CacheConfig::new(
            harness._tmp.path().join("cache"),
            64 * 1024 * 1024,
        ))
        .unwrap(),
    );
    let sink: Arc<dyn RepairSink> = cache.clone();
    let policy = RepairPolicy::new(64, Duration::from_secs(10), sink);
    let engine = Engine::with_repair(harness.source.clone(), 8, policy);
    let release = engine.open("cached", &harness.nzb).await.unwrap();

    let read = read_all(release.member(0).unwrap().as_ref()).await;
    assert_eq!(read, harness.data, "the repaired member is byte-exact");
    assert_eq!(release.repair_state(), RepairState::Repaired);
    assert_eq!(
        engine.repair_state("cached"),
        Some(RepairState::Repaired),
        "the title's state follows the repair"
    );

    let stored = cache
        .get(&MessageId::parse(&id).unwrap())
        .expect("the repaired article is in the cache");
    let at = DROPPED * ARTICLE;
    assert_eq!(stored.data.as_ref(), &harness.data[at..at + ARTICLE]);
}

#[tokio::test]
async fn the_repair_budget_refuses_the_second_repair_it_cannot_afford() {
    let data = media_bytes(200 * 1024);
    let harness = harness_opts(
        FixtureKind::Plain,
        data,
        ARTICLE,
        SLICE,
        true,
        vec![ArticleRef::Index(DROPPED)],
        Vec::new(),
    )
    .await;
    // One dropped 32 KiB article is two 16 KiB slices: the first repair spends
    // the whole allowance, so the second has nothing left.
    let policy = RepairPolicy::new(2, Duration::from_secs(10), Arc::new(NullRepairSink));
    let counters = policy.counters();
    let engine = Engine::with_repair(harness.source.clone(), 8, policy);
    let release = engine.open("budget", &harness.nzb).await.unwrap();
    let member = release.member(0).unwrap();

    let mut buf = vec![0u8; 4096];
    member
        .read_at((DROPPED * ARTICLE) as u64, &mut buf)
        .await
        .expect("the first repair fits the budget");
    assert_eq!(release.repair_state(), RepairState::Repaired);
    assert!(counters.snapshot().blocks >= 2);

    // A second article goes missing after the allowance was spent.
    let second = DROPPED + 2;
    assert!(
        harness.store.remove(&harness.article_ids[second]).is_some(),
        "drop a later article"
    );
    let error = member
        .read_at((second * ARTICLE) as u64, &mut buf)
        .await
        .expect_err("the second repair is refused by the budget");
    assert!(
        matches!(&error, ReadError::Repair { detail } if detail.contains("budget")),
        "the budget is a hard refusal, got {error:?}"
    );
    assert_eq!(counters.snapshot().budget_denied, 1);
    assert_eq!(release.repair_state(), RepairState::Failed);
}

#[tokio::test]
async fn a_reopened_layout_keeps_usable_recovery_without_nntp() {
    let data = media_bytes(64 * 1024);
    let harness = harness_opts(
        FixtureKind::Plain,
        data,
        ARTICLE,
        SLICE,
        true,
        Vec::new(),
        Vec::new(),
    )
    .await;
    let policy = RepairPolicy::new(64, Duration::from_secs(10), Arc::new(NullRepairSink));
    let engine = Engine::with_repair(harness.source.clone(), 8, policy);
    let release = engine.open("reopen", &harness.nzb).await.unwrap();
    let layout = release.layout().clone();
    let usable = layout
        .parity
        .as_ref()
        .expect("the set is recorded at open")
        .usable_recovery;
    assert!(usable > 0);

    let fetches = Arc::new(AtomicUsize::new(0));
    let counting = Arc::new(CountingSource {
        inner: harness.source.clone(),
        fetches: fetches.clone(),
    });
    let reopened_engine = Engine::with_repair(
        counting,
        8,
        RepairPolicy::new(64, Duration::from_secs(10), Arc::new(NullRepairSink)),
    );
    let reopened = reopened_engine
        .reopen("reopen-again", layout, None)
        .unwrap();
    assert_eq!(fetches.load(Ordering::Relaxed), 0, "reopen fetches nothing");
    assert_eq!(
        reopened
            .layout()
            .parity
            .as_ref()
            .expect("parity survives the reopen")
            .usable_recovery,
        usable
    );
    assert_eq!(reopened.repair_state(), RepairState::Healthy);
}

/// A source that counts fetches, to prove a code path sends no NNTP.
struct CountingSource {
    inner: Arc<AtlasArticleSource>,
    fetches: Arc<AtomicUsize>,
}

impl ByteSource for CountingSource {
    async fn fetch(
        &self,
        id: &MessageId,
        hint: SizeHint,
    ) -> Result<Decoded, nzbvfs_engine::ArticleError> {
        self.fetches.fetch_add(1, Ordering::Relaxed);
        self.inner.fetch(id, hint).await
    }
}

#[tokio::test]
async fn a_slice_that_straddles_an_article_boundary_counts_as_present() {
    let data = media_bytes(200 * 1024);
    // 30 000-byte slices and 32 KiB articles never line up, so most slices
    // straddle an article boundary. Dropping the second article leaves a slice
    // that is partly inside the gap and a later slice that is present only
    // because two articles were joined.
    let harness = harness_opts(
        FixtureKind::Plain,
        data,
        32 * 1024,
        30_000,
        true,
        vec![ArticleRef::Index(1)],
        Vec::new(),
    )
    .await;
    let policy = RepairPolicy::new(64, Duration::from_secs(10), Arc::new(NullRepairSink));
    let counters = policy.counters();
    let engine = Engine::with_repair(harness.source.clone(), 8, policy);
    let release = engine.open("plain", &harness.nzb).await.unwrap();
    assert_eq!(
        release
            .layout()
            .parity
            .as_ref()
            .map(|parity| parity.block_size),
        Some(30_000),
        "the fixture must produce unaligned slices for this test to mean anything"
    );

    let member = release.member(0).unwrap();
    let read = read_all(member.as_ref()).await;
    assert_eq!(
        read, harness.data,
        "a slice spanning two articles is still a present slice"
    );
    assert_eq!(counters.snapshot().succeeded, 1);
}

#[tokio::test]
async fn a_repair_works_when_the_nzb_understates_every_article_size() {
    let data = media_bytes(200 * 1024);
    let harness = harness_opts(
        FixtureKind::Plain,
        data,
        ARTICLE,
        SLICE,
        true,
        vec![ArticleRef::Index(DROPPED)],
        Vec::new(),
    )
    .await;
    // A hostile poster can write any hint it likes into the NZB. The memory
    // cap charges what was decoded rather than the hint, and the read still
    // has to be correct.
    let mut nzb = harness.nzb.clone();
    for file in &mut nzb.files {
        for segment in &mut file.segments {
            segment.bytes = 1;
        }
    }
    let policy = RepairPolicy::new(64, Duration::from_secs(10), Arc::new(NullRepairSink));
    let engine = Engine::with_repair(harness.source.clone(), 8, policy);
    let release = engine.open("plain", &nzb).await.unwrap();

    let member = release.member(0).unwrap();
    let read = read_all(member.as_ref()).await;
    assert_eq!(
        read, harness.data,
        "a lying size hint cannot change the bytes"
    );
}

/// The PAR2 FileDesc names the media as the poster's tool saw it; the NZB
/// subject names the same bytes differently (WI-4502). Matching is by length
/// and 16 KiB hash, so the repair still finds its recovery blocks.
#[tokio::test]
async fn a_volume_whose_nzb_name_differs_from_the_par2_name_is_repaired() {
    let data = media_bytes(200 * 1024);
    let mut harness = harness(data.clone(), true).await;
    for file in &mut harness.nzb.files {
        let name = subject_name(&file.subject);
        if name == MEDIA {
            file.subject = file
                .subject
                .replace(MEDIA, "Episode.S01E01.HEVC.SDR.DDP5.1.renamed.mkv");
        }
    }
    assert!(
        harness
            .nzb
            .files
            .iter()
            .all(|file| subject_name(&file.subject) != MEDIA),
        "the NZB must no longer carry the name the PAR2 set uses"
    );
    let policy = RepairPolicy::new(64, Duration::from_secs(10), Arc::new(NullRepairSink));
    let counters = policy.counters();
    let engine = Engine::with_repair(harness.source.clone(), 8, policy);
    let release = engine.open("renamed", &harness.nzb).await.unwrap();

    let member = release.member(0).unwrap();
    let read = read_all(member.as_ref()).await;
    assert_eq!(read, harness.data, "matched by hash, not name");
    assert_eq!(counters.snapshot().succeeded, 1);
}

/// A source article that decodes cleanly (valid yEnc CRC) but carries other
/// bytes than the poster's PAR2 set describes feeds the Reed-Solomon solve
/// wrong input. The recovered bytes must be checked against the PAR2 slice
/// checksums and refused, never served (WI-4502).
#[tokio::test]
async fn recovered_bytes_that_fail_the_par2_checksums_are_never_served() {
    let data = media_bytes(200 * 1024);
    let harness = harness(data.clone(), true).await;
    let neighbour = harness.article_ids[DROPPED + 1].clone();
    let mut tampered = data.clone();
    for byte in &mut tampered[(DROPPED + 1) * ARTICLE..(DROPPED + 2) * ARTICLE] {
        *byte = byte.wrapping_add(1);
    }
    let mut replacement = None;
    nzbvfs_fixture::yenc::post_file(
        MEDIA,
        &tampered,
        &PostOptions {
            article_size: ARTICLE,
            ..Default::default()
        },
        &mut |article| {
            if article.message_id.contains(&format!(".{}.", DROPPED + 2)) {
                replacement = Some(article);
            }
        },
    );
    let mut article = replacement.expect("the tampered article was posted");
    article.message_id = neighbour.clone();
    harness.store.insert(article);

    let policy = RepairPolicy::new(64, Duration::from_secs(10), Arc::new(NullRepairSink));
    let counters = policy.counters();
    let engine = Engine::with_repair(harness.source.clone(), 8, policy);
    let release = engine.open("tampered", &harness.nzb).await.unwrap();
    let member = release.member(0).unwrap();
    let mut buf = vec![0u8; ARTICLE];
    let result = member.read_at((DROPPED * ARTICLE) as u64, &mut buf).await;
    match result {
        Err(ReadError::Repair { detail }) => assert!(
            detail.contains("failed verification"),
            "unexpected detail: {detail}"
        ),
        other => panic!("the unverified bytes must not be served: {other:?}"),
    }
    let metrics = counters.snapshot();
    assert_eq!(metrics.succeeded, 0);
    assert_eq!(metrics.failed, 1);
}

/// A source that stalls or fails every fetch except the dropped article's own,
/// so a repair (which fetches its neighbours and parity) can be made slow or
/// failing at will. It is inert until `arm` and then follows a schedule
/// measured from that moment (WI-4530 review).
struct SlowSource {
    inner: Arc<AtlasArticleSource>,
    spare: String,
    /// Until this long after arming, every other fetch waits for it and then
    /// reports the article missing.
    fail_until: Duration,
    /// After `fail_until`, each other fetch waits this long...
    then_delay: Duration,
    /// ...and then reports missing (true) or serves the real article (false).
    then_fail: bool,
    armed: std::sync::OnceLock<tokio::time::Instant>,
}

impl SlowSource {
    fn new(
        inner: Arc<AtlasArticleSource>,
        spare: String,
        fail_until: Duration,
        then_delay: Duration,
        then_fail: bool,
    ) -> Self {
        SlowSource {
            inner,
            spare,
            fail_until,
            then_delay,
            then_fail,
            armed: std::sync::OnceLock::new(),
        }
    }

    fn arm(&self) {
        let _ = self.armed.set(tokio::time::Instant::now());
    }
}

impl ByteSource for SlowSource {
    async fn fetch(
        &self,
        id: &MessageId,
        hint: SizeHint,
    ) -> Result<Decoded, nzbvfs_engine::ArticleError> {
        let missing = || nzbvfs_engine::ArticleError::Missing { tried: Vec::new() };
        if let Some(armed) = self.armed.get().copied()
            && id.as_str() != self.spare
        {
            let until = armed + self.fail_until;
            if tokio::time::Instant::now() < until {
                tokio::time::sleep_until(until).await;
                return Err(missing());
            }
            tokio::time::sleep(self.then_delay).await;
            if self.then_fail {
                return Err(missing());
            }
        }
        self.inner.fetch(id, hint).await
    }
}

async fn slow_engine(
    deadline: Duration,
    fail_until: Duration,
    then_delay: Duration,
    then_fail: bool,
) -> (
    Harness,
    Arc<SlowSource>,
    Arc<nzbvfs_engine::Release<SlowSource>>,
    Arc<nzbvfs_article::RepairCounters>,
) {
    let harness = harness(media_bytes(200 * 1024), true).await;
    let source = Arc::new(SlowSource::new(
        harness.source.clone(),
        harness.article_ids[DROPPED].clone(),
        fail_until,
        then_delay,
        then_fail,
    ));
    let policy = RepairPolicy::new(64, deadline, Arc::new(NullRepairSink));
    let counters = policy.counters();
    let engine = Engine::with_repair(source.clone(), 8, policy);
    let release = engine.open("slow", &harness.nzb).await.unwrap();
    source.arm();
    (harness, source, release, counters)
}

/// Two reads of one damaged article: the second finds the repair running,
/// waits for it, and is served the repaired bytes rather than an error.
#[tokio::test]
async fn a_read_that_arrives_during_a_repair_is_served_after_it() {
    let (harness, _source, release, counters) = slow_engine(
        Duration::from_secs(10),
        Duration::ZERO,
        Duration::from_millis(300),
        false,
    )
    .await;
    let member = release.member(0).unwrap();
    let at = DROPPED * ARTICLE;
    let (mut first, mut second) = (vec![0u8; 4096], vec![0u8; 4096]);
    let (a, b) = tokio::join!(
        member.read_at(at as u64, &mut first),
        member.read_at(at as u64, &mut second),
    );
    assert_eq!(a.expect("the repairing read"), 4096);
    assert_eq!(b.expect("the waiting read must not fail"), 4096);
    assert_eq!(first, harness.data[at..at + 4096]);
    assert_eq!(second, harness.data[at..at + 4096]);
    assert_eq!(counters.snapshot().succeeded, 1, "one repair served both");
}

/// A repair that fails after a while, then a retry that is slow: the whole
/// waiting read stays inside ONE deadline. Before the fix each retry waited a
/// fresh deadline on its own repair, so this read took about 1.5 deadlines.
#[tokio::test]
async fn a_waiting_read_is_bounded_by_one_deadline() {
    let deadline = Duration::from_millis(1000);
    let (_harness, _source, release, _counters) = slow_engine(
        deadline,
        Duration::from_millis(300),
        Duration::from_secs(30),
        false,
    )
    .await;
    let member = release.member(0).unwrap();
    let at = (DROPPED * ARTICLE) as u64;
    // Read A starts the repair that fails at ~300 ms.
    let first = {
        let member = member.clone();
        tokio::spawn(async move {
            let mut buf = vec![0u8; 4096];
            member.read_at(at, &mut buf).await
        })
    };
    tokio::time::sleep(Duration::from_millis(100)).await;
    let started = tokio::time::Instant::now();
    let mut buf = vec![0u8; 4096];
    let error = member.read_at(at, &mut buf).await.unwrap_err();
    let elapsed = started.elapsed();
    assert!(
        matches!(error, ReadError::RepairPending { .. }),
        "the slow repair outlives the read, got {error:?}"
    );
    assert!(
        elapsed <= deadline + Duration::from_millis(150),
        "one deadline bounds the read, took {elapsed:?}"
    );
    let _ = first.await;
}

/// A repair that fails wakes the waiting read at once; the read then fails
/// cleanly inside the budget instead of sitting out the deadline.
#[tokio::test]
async fn a_failed_repair_wakes_the_waiting_read() {
    let deadline = Duration::from_secs(5);
    let (_harness, _source, release, counters) = slow_engine(
        deadline,
        Duration::from_millis(300),
        Duration::from_millis(100),
        true,
    )
    .await;
    let member = release.member(0).unwrap();
    let at = (DROPPED * ARTICLE) as u64;
    let first = {
        let member = member.clone();
        tokio::spawn(async move {
            let mut buf = vec![0u8; 4096];
            member.read_at(at, &mut buf).await
        })
    };
    tokio::time::sleep(Duration::from_millis(100)).await;
    let started = tokio::time::Instant::now();
    let mut buf = vec![0u8; 4096];
    let error = member.read_at(at, &mut buf).await.unwrap_err();
    assert!(
        matches!(error, ReadError::Repair { .. }),
        "a failed repair is a clean repair error, got {error:?}"
    );
    assert!(
        started.elapsed() < deadline,
        "the waiter was woken, not timed out: {:?}",
        started.elapsed()
    );
    assert!(matches!(
        first.await.unwrap(),
        Err(ReadError::Repair { .. })
    ));
    assert!(counters.snapshot().failed >= 1);
}

/// A source that records every message-id it fetches, to prove which
/// articles an open path downloads (WI-5531 review).
struct RecordingSource {
    inner: Arc<AtlasArticleSource>,
    fetched: Arc<std::sync::Mutex<Vec<String>>>,
}

impl ByteSource for RecordingSource {
    async fn fetch(
        &self,
        id: &MessageId,
        hint: SizeHint,
    ) -> Result<Decoded, nzbvfs_engine::ArticleError> {
        self.fetched.lock().unwrap().push(id.as_str().to_string());
        self.inner.fetch(id, hint).await
    }
}

#[tokio::test]
async fn open_without_parity_fetches_no_recovery_volumes_on_a_repair_engine() {
    let data = media_bytes(200 * 1024);
    let harness = harness(data, true).await;
    let par2_ids: std::collections::HashSet<String> = harness
        .posted
        .iter()
        .filter(|(name, _)| name.ends_with(".par2"))
        .flat_map(|(_, ids)| ids.iter().cloned())
        .collect();
    assert!(!par2_ids.is_empty(), "the fixture must carry PAR2 articles");

    let fetched = Arc::new(std::sync::Mutex::new(Vec::new()));
    let source = Arc::new(RecordingSource {
        inner: harness.source.clone(),
        fetched: fetched.clone(),
    });
    let policy = RepairPolicy::new(64, Duration::from_secs(10), Arc::new(NullRepairSink));
    let engine = Engine::with_repair(source, 8, policy);

    let ready = engine
        .open_named_without_parity("ready", "ready", &harness.nzb)
        .await
        .unwrap();
    assert!(
        ready.layout().parity.is_none(),
        "the no-parity open must not discover a recovery set"
    );
    let par2_fetched = fetched
        .lock()
        .unwrap()
        .iter()
        .filter(|id| par2_ids.contains(*id))
        .count();
    assert_eq!(par2_fetched, 0, "the no-parity open fetched PAR2 articles");

    let full = engine
        .open_named("full", "full", &harness.nzb)
        .await
        .unwrap();
    assert!(
        full.layout().parity.is_some(),
        "open_named on a repair engine still discovers parity"
    );
    assert!(
        fetched
            .lock()
            .unwrap()
            .iter()
            .any(|id| par2_ids.contains(id)),
        "open_named fetched the PAR2 index"
    );
}
