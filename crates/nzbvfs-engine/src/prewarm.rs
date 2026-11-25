//! Pre-warm the next episode while the current one plays (WI-4491).
//!
//! While a member is being streamed (a sequential run that has consumed
//! [`PrewarmConfig::sequential_bytes`]), the [`Prewarmer`] asks a
//! [`NextMemberLookup`] for the member that follows it (the next episode of
//! the same season, or the next member of a season pack) and has a
//! [`Fetcher`] pull its head and tail at low priority.
//!
//! Bounds:
//!
//! * at most [`PrewarmConfig::next`] (`NZBVFS_PREWARM_NEXT`, default 1) next
//!   members per active stream, and never a member already warm or already
//!   being streamed;
//! * the fetches are low priority by contract ([`Fetcher::fetch_low_priority`]),
//!   so the active stream's own reads go first;
//! * nothing is pinned: the fetcher fills the ordinary, evictable article
//!   cache, and the prewarmer keeps no data, only a small record per warmed
//!   member;
//! * when the stream stops (the last handle closes, or it is idle for
//!   [`PrewarmConfig::stop_after`]) the fetches still in flight are
//!   cancelled; finished ones are left to the cache and counted `unused`
//!   if nobody reads that member within `stop_after`.
//!
//! The module depends on `std` and `tokio` only, so its decision logic is
//! testable without the engine.

use std::collections::HashMap;
use std::future::Future;
use std::ops::Range;
use std::pin::Pin;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;

use tokio::task::JoinHandle;
use tokio::time::Instant;

const MIB: u64 = 1024 * 1024;
/// A read this far behind the run's furthest read still belongs to the run:
/// FUSE serves one stream's reads concurrently and out of order.
const BEHIND_BYTES: u64 = 32 * MIB;
/// A read this far ahead of the run's furthest read still belongs to it.
const GAP_BYTES: u64 = 4 * MIB;

/// A member of a release.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct MemberKey {
    pub release: String,
    pub member: String,
}

impl MemberKey {
    pub fn new(release: impl Into<String>, member: impl Into<String>) -> Self {
        MemberKey {
            release: release.into(),
            member: member.into(),
        }
    }
}

/// The member to warm, with its size (the tail range needs it).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct NextMember {
    pub key: MemberKey,
    pub size: u64,
}

/// Finds what follows a member. Implemented over the catalogue or library by
/// the embedder, and over a season pack by [`PackLookup`].
pub trait NextMemberLookup: Send + Sync {
    /// Up to `limit` members that follow `current`, nearest first.
    fn next_members(&self, current: &MemberKey, limit: usize) -> Vec<NextMember>;
}

/// A fetch failed. The prewarmer only counts it.
#[derive(Debug)]
pub struct FetchError(pub String);

pub type FetchFuture = Pin<Box<dyn Future<Output = Result<(), FetchError>> + Send>>;

/// Pulls a byte range of a member into the evictable cache at low priority:
/// behind the active stream's own reads and its read-ahead. Dropping the
/// returned future cancels the fetch.
pub trait Fetcher: Send + Sync {
    fn fetch_low_priority(&self, member: &MemberKey, range: Range<u64>) -> FetchFuture;
}

/// Pre-warm settings.
#[derive(Clone, Debug)]
pub struct PrewarmConfig {
    /// Next members warmed per active stream; 0 turns pre-warm off.
    pub next: usize,
    pub head_bytes: u64,
    pub tail_bytes: u64,
    /// Stream idle time after which it counts as stopped, and how long a
    /// finished warm-up waits to be read after its stream stops.
    pub stop_after: Duration,
    /// Bytes a run must consume before it counts as a stream.
    pub sequential_bytes: u64,
}

impl Default for PrewarmConfig {
    fn default() -> Self {
        PrewarmConfig {
            next: 1,
            head_bytes: 16 * MIB,
            tail_bytes: 4 * MIB,
            stop_after: Duration::from_secs(5 * 60),
            sequential_bytes: MIB,
        }
    }
}

impl PrewarmConfig {
    /// Read `NZBVFS_PREWARM_NEXT`, `NZBVFS_PREWARM_HEAD_MIB`,
    /// `NZBVFS_PREWARM_TAIL_MIB` and `NZBVFS_PREWARM_STOP_MINUTES` through
    /// `get`; unset or unparsable values keep the default.
    pub fn from_env(get: impl Fn(&str) -> Option<String>) -> Self {
        let num = |name: &str| get(name).and_then(|v| v.trim().parse::<u64>().ok());
        let mut config = PrewarmConfig::default();
        if let Some(n) = num("NZBVFS_PREWARM_NEXT") {
            config.next = n as usize;
        }
        if let Some(n) = num("NZBVFS_PREWARM_HEAD_MIB") {
            config.head_bytes = n.saturating_mul(MIB);
        }
        if let Some(n) = num("NZBVFS_PREWARM_TAIL_MIB") {
            config.tail_bytes = n.saturating_mul(MIB);
        }
        if let Some(n) = num("NZBVFS_PREWARM_STOP_MINUTES") {
            config.stop_after = Duration::from_secs(n.saturating_mul(60));
        }
        config
    }
}

/// How warmed members turned out.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct PrewarmCounts {
    /// Read after being warmed.
    pub used: u64,
    /// Cancelled, failed, or never read.
    pub unused: u64,
}

#[derive(Default)]
struct Counters {
    used: AtomicU64,
    unused: AtomicU64,
}

struct StreamState {
    /// The furthest read end of the current run.
    expected: u64,
    consumed: u64,
    last_read: Instant,
    started: bool,
    watcher: Option<JoinHandle<()>>,
}

impl StreamState {
    fn new(now: Instant, offset: u64) -> Self {
        StreamState {
            expected: offset,
            consumed: 0,
            last_read: now,
            started: false,
            watcher: None,
        }
    }

    fn observe(&mut self, offset: u64, len: u64, now: Instant) {
        self.last_read = now;
        let end = offset.saturating_add(len);
        let in_run = offset.saturating_add(BEHIND_BYTES) >= self.expected
            && offset <= self.expected.saturating_add(GAP_BYTES);
        if in_run {
            if end > self.expected {
                self.consumed = self.consumed.saturating_add(end - self.expected);
                self.expected = end;
            }
        } else {
            // A seek: a new run.
            self.expected = end;
            self.consumed = len;
        }
    }
}

struct WarmEntry {
    owner: MemberKey,
    /// The head and tail are fetched.
    ready: bool,
    /// Once the owner has stopped: when an unread entry counts as unused.
    expires: Option<Instant>,
    /// The fetch, while it runs.
    task: Option<JoinHandle<()>>,
}

#[derive(Default)]
struct Inner {
    streams: HashMap<MemberKey, StreamState>,
    warm: HashMap<MemberKey, WarmEntry>,
}

impl Inner {
    fn sweep(&mut self, now: Instant, counters: &Counters) {
        self.warm.retain(|_, entry| {
            let expired = entry.ready && entry.expires.is_some_and(|at| at <= now);
            if expired {
                counters.unused.fetch_add(1, Ordering::Relaxed);
            }
            !expired
        });
    }
}

struct Shared {
    config: PrewarmConfig,
    lookup: Arc<dyn NextMemberLookup>,
    fetcher: Arc<dyn Fetcher>,
    inner: Mutex<Inner>,
    counters: Counters,
}

impl Shared {
    fn lock(&self) -> MutexGuard<'_, Inner> {
        self.inner.lock().unwrap_or_else(|e| e.into_inner())
    }
}

/// Warms the next member of each active stream. Cheap to clone.
#[derive(Clone)]
pub struct Prewarmer {
    shared: Arc<Shared>,
}

impl Prewarmer {
    pub fn new(
        config: PrewarmConfig,
        lookup: Arc<dyn NextMemberLookup>,
        fetcher: Arc<dyn Fetcher>,
    ) -> Self {
        Prewarmer {
            shared: Arc::new(Shared {
                config,
                lookup,
                fetcher,
                inner: Mutex::new(Inner::default()),
                counters: Counters::default(),
            }),
        }
    }

    /// A read of `len` bytes at `offset` of `key` was served. Call from a
    /// tokio runtime.
    pub fn note_read(&self, key: &MemberKey, offset: u64, len: u64) {
        if len == 0 || self.shared.config.next == 0 {
            return;
        }
        let shared = &self.shared;
        let now = Instant::now();
        let start_warm;
        {
            let mut inner = shared.lock();
            inner.sweep(now, &shared.counters);
            if inner.warm.remove(key).is_some() {
                // The warmed member is being read. A fetch still running
                // finishes on its own: the reads join it.
                shared.counters.used.fetch_add(1, Ordering::Relaxed);
            }
            let is_new = !inner.streams.contains_key(key);
            let stream = inner
                .streams
                .entry(key.clone())
                .or_insert_with(|| StreamState::new(now, offset));
            stream.observe(offset, len, now);
            start_warm = !stream.started && stream.consumed >= shared.config.sequential_bytes;
            if start_warm {
                stream.started = true;
            }
            if is_new {
                stream.watcher = Some(tokio::spawn(watch_idle(shared.clone(), key.clone())));
            }
        }
        if start_warm {
            self.start_warming(key);
        }
    }

    /// The stream of `key` stopped (its last handle closed). Fetches still
    /// running for it are cancelled.
    pub fn stream_stopped(&self, key: &MemberKey) {
        stop_stream(&self.shared, key);
    }

    /// Outcomes so far. Entries whose wait has run out are settled first.
    pub fn counts(&self) -> PrewarmCounts {
        let shared = &self.shared;
        shared.lock().sweep(Instant::now(), &shared.counters);
        PrewarmCounts {
            used: shared.counters.used.load(Ordering::Relaxed),
            unused: shared.counters.unused.load(Ordering::Relaxed),
        }
    }

    /// Members currently warm or being warmed.
    pub fn warm_members(&self) -> usize {
        self.shared.lock().warm.len()
    }

    /// The `nzbvfs_prewarm_total` counter in Prometheus text format.
    pub fn render_metrics(&self) -> String {
        let counts = self.counts();
        format!(
            "# HELP nzbvfs_prewarm_total Next-member pre-warms by outcome.\n\
             # TYPE nzbvfs_prewarm_total counter\n\
             nzbvfs_prewarm_total{{outcome=\"used\"}} {}\n\
             nzbvfs_prewarm_total{{outcome=\"unused\"}} {}\n",
            counts.used, counts.unused
        )
    }

    fn start_warming(&self, key: &MemberKey) {
        let shared = &self.shared;
        let found = shared.lookup.next_members(key, shared.config.next);
        let mut inner = shared.lock();
        if !inner.streams.contains_key(key) {
            return;
        }
        for next in found.into_iter().take(shared.config.next) {
            if next.key == *key
                || inner.warm.contains_key(&next.key)
                || inner.streams.contains_key(&next.key)
            {
                continue;
            }
            let task = tokio::spawn(warm_one(shared.clone(), next.clone()));
            inner.warm.insert(
                next.key,
                WarmEntry {
                    owner: key.clone(),
                    ready: false,
                    expires: None,
                    task: Some(task),
                },
            );
        }
    }
}

fn stop_stream(shared: &Arc<Shared>, key: &MemberKey) {
    let now = Instant::now();
    let mut inner = shared.lock();
    if let Some(stream) = inner.streams.remove(key)
        && let Some(watcher) = stream.watcher
    {
        watcher.abort();
    }
    let owned: Vec<MemberKey> = inner
        .warm
        .iter()
        .filter(|(_, entry)| entry.owner == *key)
        .map(|(member, _)| member.clone())
        .collect();
    for member in owned {
        let Some(entry) = inner.warm.get_mut(&member) else {
            continue;
        };
        if entry.ready {
            entry.expires = Some(now + shared.config.stop_after);
        } else if let Some(entry) = inner.warm.remove(&member) {
            if let Some(task) = entry.task {
                task.abort();
            }
            shared.counters.unused.fetch_add(1, Ordering::Relaxed);
        }
    }
    inner.sweep(now, &shared.counters);
}

/// Stops the stream once it has been idle for `stop_after`.
async fn watch_idle(shared: Arc<Shared>, key: MemberKey) {
    loop {
        let last = match shared.lock().streams.get(&key) {
            Some(stream) => stream.last_read,
            None => return,
        };
        let deadline = last + shared.config.stop_after;
        tokio::time::sleep_until(deadline).await;
        let idle = match shared.lock().streams.get(&key) {
            Some(stream) => stream.last_read + shared.config.stop_after <= Instant::now(),
            None => return,
        };
        if idle {
            stop_stream(&shared, &key);
            return;
        }
    }
}

async fn warm_one(shared: Arc<Shared>, next: NextMember) {
    let config = &shared.config;
    let head_end = config.head_bytes.min(next.size);
    let tail_start = next.size.saturating_sub(config.tail_bytes).max(head_end);
    let mut ranges = Vec::new();
    if head_end > 0 {
        ranges.push(0..head_end);
    }
    if tail_start < next.size {
        ranges.push(tail_start..next.size);
    }
    let mut ok = true;
    for range in ranges {
        if shared
            .fetcher
            .fetch_low_priority(&next.key, range)
            .await
            .is_err()
        {
            ok = false;
            break;
        }
    }
    let mut inner = shared.lock();
    if ok {
        if let Some(entry) = inner.warm.get_mut(&next.key) {
            entry.ready = true;
            entry.task = None;
        }
    } else if inner.warm.remove(&next.key).is_some() {
        shared.counters.unused.fetch_add(1, Ordering::Relaxed);
    }
}

/// `(season, episode)` from the first `SxxEyy` in `name`, any case.
pub fn episode_of(name: &str) -> Option<(u32, u32)> {
    let bytes = name.as_bytes();
    let digits = |from: usize| {
        let len = bytes[from..]
            .iter()
            .take_while(|b| b.is_ascii_digit())
            .count();
        (len > 0).then(|| (name[from..from + len].parse::<u32>().ok(), len))
    };
    for at in 0..bytes.len() {
        if !bytes[at].eq_ignore_ascii_case(&b's') {
            continue;
        }
        let Some((Some(season), season_len)) = digits(at + 1) else {
            continue;
        };
        let e_at = at + 1 + season_len;
        if e_at < bytes.len()
            && bytes[e_at].eq_ignore_ascii_case(&b'e')
            && let Some((Some(episode), _)) = digits(e_at + 1)
        {
            return Some((season, episode));
        }
    }
    None
}

/// Next-member lookup over the media members of one release (a season pack):
/// the next episode of the same season by `SxxEyy`, or, for members without
/// an episode tag, the next member in list order.
pub struct PackLookup {
    release: String,
    members: Vec<(String, u64)>,
}

impl PackLookup {
    pub fn new(release: impl Into<String>, members: Vec<(String, u64)>) -> Self {
        PackLookup {
            release: release.into(),
            members,
        }
    }
}

impl NextMemberLookup for PackLookup {
    fn next_members(&self, current: &MemberKey, limit: usize) -> Vec<NextMember> {
        if current.release != self.release {
            return Vec::new();
        }
        let next = |(name, size): &(String, u64)| NextMember {
            key: MemberKey::new(self.release.clone(), name.clone()),
            size: *size,
        };
        match episode_of(&current.member) {
            Some((season, episode)) => {
                let mut later: Vec<(u32, &(String, u64))> = self
                    .members
                    .iter()
                    .filter_map(|m| {
                        let (s, e) = episode_of(&m.0)?;
                        (s == season && e > episode).then_some((e, m))
                    })
                    .collect();
                later.sort_by_key(|(e, _)| *e);
                later
                    .into_iter()
                    .take(limit)
                    .map(|(_, m)| next(m))
                    .collect()
            }
            None => {
                let Some(at) = self.members.iter().position(|m| m.0 == current.member) else {
                    return Vec::new();
                };
                self.members[at + 1..]
                    .iter()
                    .take(limit)
                    .map(next)
                    .collect()
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::AtomicUsize;

    const SIZE: u64 = 100 * MIB;

    #[derive(Default)]
    struct FakeFetcher {
        calls: Mutex<Vec<(MemberKey, Range<u64>)>>,
        /// Fetches never finish, so they can be cancelled.
        hold: bool,
        dropped: Arc<AtomicUsize>,
    }

    struct DropCount(Arc<AtomicUsize>);
    impl Drop for DropCount {
        fn drop(&mut self) {
            self.0.fetch_add(1, Ordering::SeqCst);
        }
    }

    impl Fetcher for FakeFetcher {
        fn fetch_low_priority(&self, member: &MemberKey, range: Range<u64>) -> FetchFuture {
            self.calls.lock().unwrap().push((member.clone(), range));
            let hold = self.hold;
            let guard = DropCount(self.dropped.clone());
            Box::pin(async move {
                let _guard = guard;
                if hold {
                    std::future::pending::<()>().await;
                }
                Ok(())
            })
        }
    }

    fn episode(n: u32) -> MemberKey {
        MemberKey::new("pack", format!("Show.S01E{n:02}.mkv"))
    }

    fn catalogue() -> Arc<dyn NextMemberLookup> {
        Arc::new(PackLookup::new(
            "pack",
            (1..=3)
                .map(|n| (format!("Show.S01E{n:02}.mkv"), SIZE))
                .collect(),
        ))
    }

    fn setup(config: PrewarmConfig, hold: bool) -> (Prewarmer, Arc<FakeFetcher>) {
        let fetcher = Arc::new(FakeFetcher {
            hold,
            ..Default::default()
        });
        (
            Prewarmer::new(config, catalogue(), fetcher.clone()),
            fetcher,
        )
    }

    async fn settle() {
        tokio::time::sleep(Duration::from_millis(1)).await;
    }

    /// Stream `key` sequentially for `mib` MiB.
    fn stream(prewarmer: &Prewarmer, key: &MemberKey, mib: u64) {
        for i in 0..mib {
            prewarmer.note_read(key, i * MIB, MIB);
        }
    }

    fn calls(fetcher: &FakeFetcher) -> Vec<(MemberKey, Range<u64>)> {
        fetcher.calls.lock().unwrap().clone()
    }

    #[tokio::test(start_paused = true)]
    async fn streaming_e01_warms_head_and_tail_of_e02_only() {
        let (prewarmer, fetcher) = setup(PrewarmConfig::default(), false);
        stream(&prewarmer, &episode(1), 4);
        settle().await;
        assert_eq!(
            calls(&fetcher),
            vec![
                (episode(2), 0..16 * MIB),
                (episode(2), SIZE - 4 * MIB..SIZE),
            ]
        );
        assert_eq!(prewarmer.warm_members(), 1);
        // More reads of E01 warm nothing further.
        stream(&prewarmer, &episode(1), 8);
        settle().await;
        assert_eq!(calls(&fetcher).len(), 2);
    }

    #[tokio::test(start_paused = true)]
    async fn a_short_read_is_not_a_stream() {
        let (prewarmer, fetcher) = setup(PrewarmConfig::default(), false);
        prewarmer.note_read(&episode(1), 0, 512 * 1024);
        // A seek resets the run.
        prewarmer.note_read(&episode(1), 60 * MIB, 512 * 1024);
        settle().await;
        assert!(calls(&fetcher).is_empty());
    }

    #[tokio::test(start_paused = true)]
    async fn stopping_the_stream_cancels_the_fetch() {
        let (prewarmer, fetcher) = setup(PrewarmConfig::default(), true);
        stream(&prewarmer, &episode(1), 2);
        settle().await;
        assert_eq!(calls(&fetcher).len(), 1, "the head fetch is in flight");
        assert_eq!(fetcher.dropped.load(Ordering::SeqCst), 0);
        prewarmer.stream_stopped(&episode(1));
        settle().await;
        assert_eq!(fetcher.dropped.load(Ordering::SeqCst), 1, "fetch cancelled");
        assert_eq!(prewarmer.warm_members(), 0);
        assert_eq!(prewarmer.counts(), PrewarmCounts { used: 0, unused: 1 });
    }

    #[tokio::test(start_paused = true)]
    async fn an_idle_stream_is_cancelled_after_the_stop_window() {
        let (prewarmer, fetcher) = setup(PrewarmConfig::default(), true);
        stream(&prewarmer, &episode(1), 2);
        settle().await;
        tokio::time::sleep(Duration::from_secs(4 * 60)).await;
        assert_eq!(fetcher.dropped.load(Ordering::SeqCst), 0);
        tokio::time::sleep(Duration::from_secs(61)).await;
        assert_eq!(fetcher.dropped.load(Ordering::SeqCst), 1);
        assert_eq!(prewarmer.counts().unused, 1);
    }

    #[tokio::test(start_paused = true)]
    async fn reading_the_warmed_member_counts_used() {
        let (prewarmer, _fetcher) = setup(PrewarmConfig::default(), false);
        stream(&prewarmer, &episode(1), 2);
        settle().await;
        prewarmer.note_read(&episode(2), 0, 512 * 1024);
        assert_eq!(prewarmer.counts(), PrewarmCounts { used: 1, unused: 0 });
        assert_eq!(prewarmer.warm_members(), 0);
    }

    #[tokio::test(start_paused = true)]
    async fn a_finished_warmup_nobody_reads_counts_unused_after_the_wait() {
        let (prewarmer, _fetcher) = setup(PrewarmConfig::default(), false);
        stream(&prewarmer, &episode(1), 2);
        settle().await;
        prewarmer.stream_stopped(&episode(1));
        assert_eq!(prewarmer.counts(), PrewarmCounts::default());
        assert_eq!(prewarmer.warm_members(), 1, "left to the evictable cache");
        tokio::time::sleep(Duration::from_secs(5 * 60 + 1)).await;
        assert_eq!(prewarmer.counts(), PrewarmCounts { used: 0, unused: 1 });
        assert_eq!(prewarmer.warm_members(), 0);
    }

    #[tokio::test(start_paused = true)]
    async fn the_bound_is_per_stream_and_off_at_zero() {
        let config = PrewarmConfig {
            next: 2,
            ..Default::default()
        };
        let (prewarmer, fetcher) = setup(config, false);
        stream(&prewarmer, &episode(1), 2);
        settle().await;
        let members: Vec<_> = calls(&fetcher).into_iter().map(|c| c.0).collect();
        assert!(members.contains(&episode(2)) && members.contains(&episode(3)));
        assert_eq!(members.len(), 4);

        let off = PrewarmConfig {
            next: 0,
            ..Default::default()
        };
        let (prewarmer, fetcher) = setup(off, false);
        stream(&prewarmer, &episode(1), 4);
        settle().await;
        assert!(calls(&fetcher).is_empty());
    }

    #[tokio::test(start_paused = true)]
    async fn a_member_already_warm_or_streaming_is_not_warmed_again() {
        let (prewarmer, fetcher) = setup(PrewarmConfig::default(), false);
        stream(&prewarmer, &episode(1), 2);
        // Another viewer of E01 does not repeat the warm-up.
        let again = MemberKey::new("pack", "Show.S01E01.mkv");
        stream(&prewarmer, &again, 2);
        settle().await;
        assert_eq!(calls(&fetcher).len(), 2);
        // E03 is being streamed: streaming E02 warms nothing for it.
        stream(&prewarmer, &episode(3), 2);
        settle().await;
        let before = calls(&fetcher).len();
        stream(&prewarmer, &episode(2), 4);
        settle().await;
        assert_eq!(calls(&fetcher).len(), before);
    }

    #[tokio::test(start_paused = true)]
    async fn a_member_shorter_than_the_head_is_fetched_once() {
        let fetcher = Arc::new(FakeFetcher::default());
        let lookup = Arc::new(PackLookup::new(
            "pack",
            vec![
                ("Show.S01E01.mkv".into(), SIZE),
                ("Show.S01E02.mkv".into(), 10 * MIB),
            ],
        ));
        let prewarmer = Prewarmer::new(PrewarmConfig::default(), lookup, fetcher.clone());
        stream(&prewarmer, &episode(1), 2);
        settle().await;
        assert_eq!(calls(&fetcher), vec![(episode(2), 0..10 * MIB)]);
    }

    #[test]
    fn season_lookup_picks_the_next_episode_in_the_same_season() {
        assert_eq!(episode_of("Show.S01E02.1080p.mkv"), Some((1, 2)));
        assert_eq!(episode_of("show.s10e11.mkv"), Some((10, 11)));
        assert_eq!(episode_of("Season.mkv"), None);
        let lookup = PackLookup::new(
            "pack",
            vec![
                ("Show.S01E03.mkv".into(), 3),
                ("Show.S02E02.mkv".into(), 9),
                ("Show.S01E01.mkv".into(), 1),
                ("Show.S01E02.mkv".into(), 2),
            ],
        );
        let next = lookup.next_members(&episode(1), 1);
        assert_eq!(next.len(), 1);
        assert_eq!(next[0].key, episode(2));
        assert_eq!(lookup.next_members(&episode(3), 1), vec![]);
        assert_eq!(
            lookup.next_members(&MemberKey::new("other", "x"), 1),
            vec![]
        );
        // Untagged members follow list order.
        let plain = PackLookup::new("p", vec![("a.mkv".into(), 1), ("b.mkv".into(), 2)]);
        assert_eq!(
            plain.next_members(&MemberKey::new("p", "a.mkv"), 1)[0]
                .key
                .member,
            "b.mkv"
        );
    }

    #[test]
    fn config_reads_the_environment() {
        let config = PrewarmConfig::from_env(|name| match name {
            "NZBVFS_PREWARM_NEXT" => Some("2".into()),
            "NZBVFS_PREWARM_HEAD_MIB" => Some("8".into()),
            "NZBVFS_PREWARM_STOP_MINUTES" => Some("junk".into()),
            _ => None,
        });
        assert_eq!(config.next, 2);
        assert_eq!(config.head_bytes, 8 * MIB);
        assert_eq!(config.tail_bytes, 4 * MIB);
        assert_eq!(config.stop_after, Duration::from_secs(300));
    }

    #[tokio::test(start_paused = true)]
    async fn metrics_render_both_outcomes() {
        let (prewarmer, _fetcher) = setup(PrewarmConfig::default(), false);
        let text = prewarmer.render_metrics();
        assert!(text.contains("nzbvfs_prewarm_total{outcome=\"used\"} 0"));
        assert!(text.contains("nzbvfs_prewarm_total{outcome=\"unused\"} 0"));
    }
}
