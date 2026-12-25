//! Lazy open and the bounded cache of open members.
//!
//! Opening is what learns a member's size and layout, so it happens at intake.
//! The FUSE layer only reads stored layouts. The engine memoises open members
//! in an LRU of releases (16 by default) and can rebuild a member from a
//! serialised layout without a single NNTP request; the first actual read is
//! what touches the source again.

use std::collections::{HashMap, VecDeque};
use std::hash::Hash;
use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex};

use tokio::sync::Semaphore;
use tokio::task::JoinHandle;

use nzbvfs_nzb::Nzb;

use crate::error::{OpenError, invalid};
use crate::layout::Layout;
use crate::member::Member;
use crate::memory;
use crate::open;
use crate::prefetch::{PrefetchPool, PrefetchStats};
use crate::probe::{self, ProbeStore};
use crate::recovery::{RepairContext, RepairFailure, RepairPolicy, RepairState, RepairStatus};
use crate::source::ByteSource;
use crate::volume::Volume;

/// Releases kept open (WI-6419).
pub const DEFAULT_MAX_OPEN: usize = 16;

/// Members probed at once by the background intake pass, engine-wide.
pub const DEFAULT_PROBE_CONCURRENCY: usize = 4;

pub struct Engine<S: ByteSource> {
    source: Arc<S>,
    max_open: usize,
    repair: Option<RepairPolicy>,
    prefetch: Option<PrefetchPool>,
    probe: Option<Arc<ProbeStore>>,
    prewarm: Option<crate::prewarm::Prewarmer>,
    probe_limit: Arc<Semaphore>,
    probe_jobs: Mutex<Vec<JoinHandle<()>>>,
    recheck: Arc<crate::suspect::RecheckQueue>,
    cache: Mutex<Cache<S>>,
}

struct Cache<S: ByteSource> {
    /// Whole releases, so a season pack with more members than the capacity
    /// does not evict its own.
    releases: Lru<String, Arc<CachedRelease<S>>>,
}

struct CachedRelease<S: ByteSource> {
    layout: Arc<Layout>,
    members: Vec<Arc<Member<S>>>,
    repair_status: Arc<RepairStatus>,
}

impl<S: ByteSource> Drop for CachedRelease<S> {
    fn drop(&mut self) {
        memory::OPEN_RELEASES.fetch_sub(1, Ordering::Relaxed);
    }
}

impl<S: ByteSource> Cache<S> {
    fn new(max_open: usize) -> Self {
        Cache {
            releases: Lru::new(max_open),
        }
    }
}

/// A release whose member(s) are open and can be read.
pub struct Release<S: ByteSource> {
    id: String,
    layout: Arc<Layout>,
    members: Vec<Arc<Member<S>>>,
    repair_status: Arc<RepairStatus>,
}

impl<S: ByteSource> Release<S> {
    pub fn id(&self) -> &str {
        &self.id
    }

    pub fn layout(&self) -> &Layout {
        &self.layout
    }

    pub fn members(&self) -> &[Arc<Member<S>>] {
        &self.members
    }

    pub fn member(&self, index: usize) -> Option<&Arc<Member<S>>> {
        self.members.get(index)
    }

    /// Queue a repair at the Background class (at most two run at once
    /// process-wide) for the article at `seg_index` of data volume
    /// `volume_index`. `None` when the release has no repair session.
    pub fn queue_repair(
        &self,
        volume_index: usize,
        seg_index: usize,
    ) -> Option<tokio::task::JoinHandle<Result<crate::recovery::RepairOutcome, RepairFailure>>>
    where
        S: 'static,
    {
        let name = &self.layout.volumes.get(volume_index)?.name;
        let session = self.members.iter().find_map(|m| m.repair_session(name))?;
        let name = name.clone();
        Some(tokio::spawn(session.repair_background(name, seg_index)))
    }

    /// The repair session that covers the volume at `volume_index`.
    pub fn repair_session_for(
        &self,
        volume_index: usize,
    ) -> Option<Arc<crate::recovery::RepairSession<S>>> {
        let name = &self.layout.volumes.get(volume_index)?.name;
        self.members.iter().find_map(|m| m.repair_session(name))
    }

    pub fn member_by_name(&self, name: &str) -> Option<&Arc<Member<S>>> {
        self.members.iter().find(|member| member.name() == name)
    }

    /// The title's repair state: `Healthy` until a repair is needed,
    /// `Repairing` while one runs (including past the read deadline),
    /// `Repaired` after one succeeds and `Failed` when it cannot proceed.
    pub fn repair_state(&self) -> RepairState {
        self.repair_status.get()
    }

    pub fn has_parity(&self) -> bool {
        self.layout.parity.is_some()
    }
}

impl<S: ByteSource> Engine<S> {
    pub fn new(source: Arc<S>, max_open: usize) -> Self {
        Engine {
            source,
            max_open,
            repair: None,
            prefetch: None,
            probe: None,
            prewarm: None,
            probe_limit: Arc::new(Semaphore::new(DEFAULT_PROBE_CONCURRENCY)),
            probe_jobs: Mutex::new(Vec::new()),
            recheck: Arc::default(),
            cache: Mutex::new(Cache::new(max_open)),
        }
    }

    /// An engine that repairs missing or corrupt articles from PAR2 when the
    /// release carries a recovery set. Without a policy the engine is exactly
    /// the one N4 shipped: a miss is a read error.
    pub fn with_repair(source: Arc<S>, max_open: usize, repair: RepairPolicy) -> Self {
        Engine {
            source,
            max_open,
            repair: Some(repair),
            prefetch: None,
            probe: None,
            prewarm: None,
            probe_limit: Arc::new(Semaphore::new(DEFAULT_PROBE_CONCURRENCY)),
            probe_jobs: Mutex::new(Vec::new()),
            recheck: Arc::default(),
            cache: Mutex::new(Cache::new(max_open)),
        }
    }

    pub fn with_default_capacity(source: Arc<S>) -> Self {
        Self::new(source, DEFAULT_MAX_OPEN)
    }

    /// Prefetch articles ahead of reads on reopened releases, with at most
    /// `concurrency` background fetches in flight engine-wide, shared
    /// round-robin between the streams that want them. Use only with a
    /// caching source. `0` leaves prefetch off.
    pub fn with_prefetch(mut self, concurrency: usize) -> Self {
        self.prefetch = (concurrency > 0).then(|| PrefetchPool::new(concurrency));
        self
    }

    /// Cap each stream's readahead window at `bytes` (default 64 MiB). Call
    /// after [`Self::with_prefetch`]; without prefetch it does nothing.
    pub fn with_prefetch_window(mut self, bytes: u64) -> Self {
        self.prefetch = self.prefetch.take().map(|pool| pool.with_max_window(bytes));
        self
    }

    /// Tune streaming: the most articles one stream keeps in flight, the floor
    /// of a sequential run's window, and the open-time head and tail bursts,
    /// all in bytes. Call after [`Self::with_prefetch`].
    pub fn with_streaming(
        mut self,
        stream_inflight: usize,
        window_floor: u64,
        burst_head: u64,
        burst_tail: u64,
    ) -> Self {
        self.prefetch = self.prefetch.take().map(|pool| {
            pool.with_stream_inflight(stream_inflight)
                .with_window_floor(window_floor)
                .with_burst(burst_head, burst_tail)
        });
        self
    }

    /// Choose the prefetch scheduler: `true` is the WI-4497 fair share,
    /// `false` the pre-WI-4497 per-stream cap. No effect without prefetch.
    pub fn with_fair_share(mut self, on: bool) -> Self {
        self.prefetch = self.prefetch.take().map(|pool| pool.with_fair_share(on));
        self
    }

    /// WI-4503: burst at the first read's offset instead of the file's head,
    /// and keep the tail burst small. No effect without prefetch.
    pub fn with_burst_at_read(mut self, on: bool) -> Self {
        self.prefetch = self.prefetch.take().map(|pool| pool.with_burst_at_read(on));
        self
    }

    /// WI-4504: only the first `articles` of an open's burst are urgent
    /// (oldest open first); `0` is off. No effect without prefetch.
    pub fn with_startup_articles(mut self, articles: usize) -> Self {
        self.prefetch = self
            .prefetch
            .take()
            .map(|pool| pool.with_startup_articles(articles));
        self
    }

    /// Whether the fair-share scheduler is on (`None` without prefetch).
    pub fn fair_share(&self) -> Option<bool> {
        self.prefetch.as_ref().map(|pool| pool.fair_share())
    }

    /// Keep the byte ranges a media probe reads, recorded once when a release
    /// is first opened (intake) and served to later reads without a fetch.
    pub fn with_probe_store(mut self, store: Arc<ProbeStore>) -> Self {
        self.probe = Some(store);
        self
    }

    /// Pre-warm the next member of each streamed member (WI-4491). Call
    /// before any release is opened.
    pub fn with_prewarm(mut self, prewarmer: crate::prewarm::Prewarmer) -> Self {
        self.prewarm = Some(prewarmer);
        self
    }

    /// The pre-warm, for its `nzbvfs_prewarm_total` metric.
    pub fn prewarm(&self) -> Option<&crate::prewarm::Prewarmer> {
        self.prewarm.as_ref()
    }

    /// Probe at most `n` members at once in the background intake pass
    /// (default 4, at least 1). Call before any release is opened.
    pub fn with_probe_concurrency(mut self, n: usize) -> Self {
        self.probe_limit = Arc::new(Semaphore::new(n.max(1)));
        self
    }

    /// Wait for every background probe pass started so far to finish.
    /// Shutdown calls this (or [`Self::cancel_probes`]); reads never need it.
    pub async fn wait_probes(&self) {
        loop {
            let jobs = self.take_probe_jobs();
            if jobs.is_empty() {
                return;
            }
            for job in jobs {
                let _ = job.await;
            }
        }
    }

    /// Abort every background probe pass. A member whose pass is cut short
    /// simply keeps reading articles; nothing partial is stored.
    pub fn cancel_probes(&self) {
        for job in self.take_probe_jobs() {
            job.abort();
        }
    }

    fn take_probe_jobs(&self) -> Vec<JoinHandle<()>> {
        self.probe_jobs
            .lock()
            .map(|mut jobs| std::mem::take(&mut *jobs))
            .unwrap_or_default()
    }

    /// Attribute fetched bytes to the current in-flight level; call about
    /// once a second (the scaling table of `/metrics`).
    pub fn sample_scaling(&self) {
        if let Some(pool) = &self.prefetch {
            pool.sample_scaling(nzbvfs_article::telemetry::global().snapshot().fetch_bytes);
        }
    }

    /// The readahead budget's queue depth and use, or `None` when prefetch
    /// is off.
    pub fn prefetch_stats(&self) -> Option<PrefetchStats> {
        self.prefetch.as_ref().map(PrefetchPool::stats)
    }

    /// The article source the engine reads through.
    pub fn source(&self) -> &Arc<S> {
        &self.source
    }

    pub fn max_open(&self) -> usize {
        self.max_open
    }

    pub fn cached_members(&self) -> usize {
        self.cache
            .lock()
            .map(|cache| cache.releases.map.values().map(|r| r.members.len()).sum())
            .unwrap_or(0)
    }

    /// The streamed-repair limits (the defaults when repair is off).
    pub fn stream_settings(&self) -> crate::recovery::StreamSettings {
        self.repair
            .as_ref()
            .map(RepairPolicy::stream_settings)
            .unwrap_or_default()
    }

    /// The process-wide repair counters, when repair is enabled.
    pub fn repair_counters(&self) -> Option<Arc<nzbvfs_article::RepairCounters>> {
        self.repair.as_ref().map(RepairPolicy::counters)
    }

    /// The repair state of a release this engine has open, by release id.
    /// Status polls ask this for every job, so it does not count as a use.
    pub fn repair_state(&self, release_id: &str) -> Option<RepairState> {
        let cache = self.cache.lock().ok()?;
        cache
            .releases
            .peek(&release_id.to_string())
            .map(|release| release.repair_status.get())
    }

    /// Open a release, or return the cached one. No NNTP happens on a hit.
    pub async fn open(&self, release_id: &str, nzb: &Nzb) -> Result<Arc<Release<S>>, OpenError> {
        self.open_named(release_id, release_id, nzb).await
    }

    /// [`Engine::open`] with the release's name, the `release=` key on the
    /// repair log lines. The id stays the cache key.
    pub async fn open_named(
        &self,
        release_id: &str,
        release_name: &str,
        nzb: &Nzb,
    ) -> Result<Arc<Release<S>>, OpenError> {
        self.open_inner(release_id, release_name, nzb, true).await
    }

    /// [`Engine::open_named`] without PAR2 recovery: no recovery set is
    /// discovered or downloaded, even when the engine has a repair policy.
    /// For callers (ready sync, probe) that report unreadable releases
    /// upstream instead of repairing them inline.
    pub async fn open_named_without_parity(
        &self,
        release_id: &str,
        release_name: &str,
        nzb: &Nzb,
    ) -> Result<Arc<Release<S>>, OpenError> {
        self.open_inner(release_id, release_name, nzb, false).await
    }

    async fn open_inner(
        &self,
        release_id: &str,
        release_name: &str,
        nzb: &Nzb,
        with_parity: bool,
    ) -> Result<Arc<Release<S>>, OpenError> {
        if let Some(release) = self.cached(release_id)? {
            return Ok(release);
        }
        let status = Arc::new(RepairStatus::default());
        let context = self
            .repair
            .as_ref()
            .filter(|_| with_parity)
            .map(|policy| RepairContext {
                policy,
                status: &status,
                release: release_name,
            });
        let (layout, members) = open::build(self.source.clone(), nzb, context).await?;
        // A fresh import replaces any earlier release under this id.
        self.recheck.forget(release_id);
        self.attach_probe_sync(release_id, &members);
        let release = Arc::new(Release {
            id: release_id.to_string(),
            layout: layout.clone(),
            members: members.clone(),
            repair_status: status,
        });
        self.store(&release)?;
        // Published: the caller can serve the release now. The probe pass
        // runs behind it, so intake time does not grow with the member count.
        self.spawn_probe_pass(release_id, &members);
        Ok(release)
    }

    /// Whether this release is already open, so a caller can skip work whose
    /// only purpose is to feed [`Engine::reopen`] a first time.
    pub fn is_open(&self, release_id: &str) -> bool {
        self.cache
            .lock()
            .map(|mut cache| cache.releases.get(&release_id.to_string()).is_some())
            .unwrap_or(false)
    }

    /// Reopen from a stored layout. This touches no article: it is the path a
    /// restart takes for a catalogue row that is already `ready`.
    ///
    /// A stored layout carries no key, so an encrypted release is unlocked
    /// here from the archive password the caller read back out of the NZB.
    /// A cached release returns before that work, so reopening the same
    /// release repeatedly derives the key once.
    pub fn reopen(
        &self,
        release_id: &str,
        layout: Layout,
        password: Option<&str>,
    ) -> Result<Arc<Release<S>>, OpenError> {
        self.reopen_named(release_id, release_id, layout, password)
    }

    /// [`Engine::reopen`] with the release's name (see [`Engine::open_named`]).
    pub fn reopen_named(
        &self,
        release_id: &str,
        release_name: &str,
        mut layout: Layout,
        password: Option<&str>,
    ) -> Result<Arc<Release<S>>, OpenError> {
        if let Some(release) = self.cached(release_id)? {
            return Ok(release);
        }
        layout.validate()?;
        layout.unlock(password)?;
        let layout = Arc::new(layout);
        let status = Arc::new(RepairStatus::default());
        let mut volumes = Vec::with_capacity(layout.volumes.len());
        for volume in &layout.volumes {
            let volume = Volume::from_layout(volume, self.source.clone())?;
            if let Some(pool) = &self.prefetch {
                volume.attach_prefetch(pool);
            }
            volumes.push(Arc::new(volume));
        }
        if let (Some(policy), Some(parity)) = (self.repair.as_ref(), layout.parity.as_ref()) {
            let session = policy.session(
                self.source.clone(),
                parity,
                &layout.volumes,
                status.clone(),
                release_name,
            );
            for volume in &volumes {
                volume.attach_repair(session.clone());
            }
        }
        let key = layout.key();
        let members: Vec<Arc<Member<S>>> = layout
            .members
            .iter()
            .map(|member| Arc::new(Member::new(member.clone(), volumes.clone(), key)))
            .collect();
        self.attach_probe_sync(release_id, &members);
        let release = Arc::new(Release {
            id: release_id.to_string(),
            layout: layout.clone(),
            members: members.clone(),
            repair_status: status,
        });
        self.store(&release)?;
        Ok(release)
    }

    /// Releases a read proved incomplete, each queued once, for the caller
    /// to re-check in full (WI-4533).
    pub fn take_recheck_requests(&self) -> Vec<String> {
        self.recheck.take()
    }

    /// A re-check of `release_id` finished, or the release was replaced or
    /// deleted: forget it so the suspect queue stays bounded and a later
    /// failure may queue it again (WI-4534).
    pub fn finish_recheck(&self, release_id: &str) {
        self.recheck.forget(release_id);
    }

    /// Queue `release_id` for a full re-check (status API). False when it is
    /// already queued or being re-checked.
    pub fn request_recheck(&self, release_id: &str) -> bool {
        self.recheck.request(release_id)
    }

    /// Releases the suspect queue still tracks (queued or being re-checked).
    pub fn recheck_tracked(&self) -> usize {
        self.recheck.tracked()
    }

    fn attach_probe_sync(&self, release_id: &str, members: &[Arc<Member<S>>]) {
        for member in members {
            member.attach_recheck(self.recheck.clone(), release_id.to_string());
            if let Some(prewarmer) = &self.prewarm {
                let key = crate::prewarm::MemberKey::new(release_id, member.name());
                member.attach_prewarm(prewarmer.clone(), key);
            }
        }
        if let Some(store) = &self.probe {
            for (index, member) in members.iter().enumerate() {
                let key = probe::member_key(release_id, index, member.name(), member.size());
                member.attach_probe(store.clone(), key);
            }
        }
    }

    /// Record, in the background, the ranges of every member that has none.
    /// Each member is one task; a shared semaphore bounds how many run at
    /// once. Reads that arrive first take the normal path. A failed pass is
    /// logged and leaves the member reading articles as before.
    fn spawn_probe_pass(&self, release_id: &str, members: &[Arc<Member<S>>]) {
        let Some(store) = &self.probe else { return };
        let mut spawned = Vec::new();
        for (index, member) in members.iter().enumerate() {
            let key = probe::member_key(release_id, index, member.name(), member.size());
            if store.has(&key) {
                continue;
            }
            let (store, member, limit) = (store.clone(), member.clone(), self.probe_limit.clone());
            let release_id = release_id.to_string();
            spawned.push(tokio::spawn(nzbvfs_article::priority::with_class(
                nzbvfs_article::priority::FetchClass::Intake,
                async move {
                    let Ok(_permit) = limit.acquire_owned().await else {
                        return;
                    };
                    let result = async {
                        let ranges =
                            probe::plan_ranges(member.as_ref(), member.size(), store.member_cap())
                                .await?;
                        store.put(&key, ranges)
                    }
                    .await;
                    if let Err(error) = result {
                        log::warn!(
                            "nzbvfs: probe pass for {release_id} member {:?} failed: {error}",
                            member.name()
                        );
                    }
                },
            )));
        }
        if let Ok(mut jobs) = self.probe_jobs.lock() {
            jobs.retain(|job| !job.is_finished());
            jobs.extend(spawned);
        }
    }

    fn cached(&self, release_id: &str) -> Result<Option<Arc<Release<S>>>, OpenError> {
        let mut cache = self
            .cache
            .lock()
            .map_err(|_| invalid("engine cache is poisoned"))?;
        Ok(cache.releases.get(&release_id.to_string()).map(|cached| {
            Arc::new(Release {
                id: release_id.to_string(),
                layout: cached.layout.clone(),
                members: cached.members.clone(),
                repair_status: cached.repair_status.clone(),
            })
        }))
    }

    fn store(&self, release: &Release<S>) -> Result<(), OpenError> {
        let mut cache = self
            .cache
            .lock()
            .map_err(|_| invalid("engine cache is poisoned"))?;
        memory::OPEN_RELEASES.fetch_add(1, Ordering::Relaxed);
        cache.releases.put(
            release.id.clone(),
            Arc::new(CachedRelease {
                layout: release.layout.clone(),
                members: release.members.clone(),
                repair_status: release.repair_status.clone(),
            }),
        );
        Ok(())
    }
}

impl<S: ByteSource> Drop for Engine<S> {
    fn drop(&mut self) {
        self.cancel_probes();
    }
}

/// A small insertion-order LRU. `front` is least recently used.
struct Lru<K: Eq + Hash + Clone, V: Clone> {
    cap: usize,
    map: HashMap<K, V>,
    order: VecDeque<K>,
}

impl<K: Eq + Hash + Clone, V: Clone> Lru<K, V> {
    fn new(cap: usize) -> Self {
        Lru {
            cap,
            map: HashMap::new(),
            order: VecDeque::new(),
        }
    }

    #[cfg(test)]
    fn len(&self) -> usize {
        self.map.len()
    }

    /// [`Self::get`] without marking the entry used.
    fn peek(&self, key: &K) -> Option<&V> {
        self.map.get(key)
    }

    fn get(&mut self, key: &K) -> Option<V> {
        let value = self.map.get(key).cloned()?;
        self.touch(key);
        Some(value)
    }

    fn put(&mut self, key: K, value: V) {
        if self.cap == 0 {
            return;
        }
        self.map.insert(key.clone(), value);
        self.touch(&key);
        while self.map.len() > self.cap {
            let Some(old) = self.order.pop_front() else {
                break;
            };
            self.map.remove(&old);
        }
    }

    fn touch(&mut self, key: &K) {
        self.order.retain(|current| current != key);
        self.order.push_back(key.clone());
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_lru_evicts_the_least_recently_used_key() {
        let mut lru = Lru::new(2);
        lru.put(1u8, "a");
        lru.put(2u8, "b");
        assert_eq!(lru.get(&1), Some("a"));
        lru.put(3u8, "c");
        assert_eq!(lru.get(&2), None, "2 was least recently used");
        assert_eq!(lru.get(&1), Some("a"));
        assert_eq!(lru.get(&3), Some("c"));
        assert_eq!(lru.len(), 2);
    }

    struct NoSource;

    impl crate::source::ArticleSource for NoSource {
        async fn fetch(
            &self,
            _id: &crate::source::MessageId,
            _hint: crate::source::SizeHint,
        ) -> Result<crate::source::Decoded, crate::source::ArticleError> {
            unreachable!("no fetch in this test")
        }

        async fn exists(&self, _id: &crate::source::MessageId) -> nzbvfs_article::Presence {
            nzbvfs_article::Presence::Present
        }
    }

    /// `NZBVFS_FAIR_SHARE` reaches the pool volumes attach to: with it off the
    /// engine's pool schedules as 63287433 (no share clamp, tail 4 MiB), with
    /// it on the WI-4497 values.
    #[test]
    fn the_fair_share_flag_reaches_the_volumes_pool() {
        const MIB: u64 = 1024 * 1024;
        for fair in [false, true] {
            let engine = Engine::new(Arc::new(NoSource), 4)
                .with_prefetch(120)
                .with_fair_share(fair)
                .with_streaming(128, 64 * MIB, 32 * MIB, if fair { MIB } else { 4 * MIB });
            assert_eq!(engine.fair_share(), Some(fair));
            let pool = engine.prefetch.as_ref().unwrap();
            // What `attach_prefetch` hands each volume is a clone of this pool.
            let lanes: Vec<_> = (0..12).map(|_| pool.lane()).collect();
            pool.set_streams_for_test(12);
            assert_eq!(pool.burst().1, if fair { MIB } else { 4 * MIB });
            let share = lanes[0].share_bytes();
            if fair {
                assert!(share < u64::MAX, "share clamp on");
            } else {
                assert_eq!(share, u64::MAX, "no clamp when off");
            }
        }
        assert_eq!(Engine::new(Arc::new(NoSource), 4).fair_share(), None);
    }
}
