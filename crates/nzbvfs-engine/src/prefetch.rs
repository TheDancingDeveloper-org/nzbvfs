//! The engine-wide readahead budget, shared fairly between streams (WI-4442).
//!
//! Each volume a stream reads keeps its own queue of planned article fetches
//! (a *lane*). One feeder task per non-empty lane takes a permit from the
//! shared, first-come-first-served semaphore, starts the lane's next fetch
//! and queues for the next permit. Every busy lane therefore has at most one
//! waiter in the semaphore's queue, so permits go round-robin between
//! streams; a stream reading alone still gets every permit.
//!
//! Before this, each planned fetch was its own task waiting on the semaphore,
//! so a stream whose window had grown to 64 MiB queued about a hundred fetches
//! ahead of a stream that started a moment later.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};

use tokio::sync::{Notify, OwnedSemaphorePermit, Semaphore};
use tokio::task::AbortHandle;

use crate::source::{ByteSource, MessageId, SizeHint};

/// A point-in-time view of the readahead budget, for `/metrics`.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct PrefetchStats {
    /// Background fetches allowed in flight engine-wide.
    pub capacity: u64,
    /// Planned fetches waiting in some stream's queue.
    pub queued: u64,
    /// Background fetches running now.
    pub in_flight: u64,
    /// Streams (volumes) with planned fetches waiting for a permit.
    pub streams: u64,
    /// Planned fetches dropped because their stream seeked away first.
    pub dropped: u64,
    /// Background fetches already running when their stream seeked away, and
    /// aborted there so the connection and the budget permit come back.
    pub cancelled: u64,
    /// Encoded bytes fetched ahead and abandoned unread.
    pub wasted_bytes: u64,
    /// `wasted_bytes` by cause: the stream seeked away, the volume was
    /// closed, or the bytes were open-burst articles (head/tail probes).
    pub wasted_seek_bytes: u64,
    pub wasted_close_bytes: u64,
    pub wasted_burst_bytes: u64,
    /// Open-to-first-byte histogram: cumulative counts at `TTFB_BUCKETS_S`
    /// (the last entry is the total).
    pub ttfb_buckets: [u64; TTFB_BUCKETS_S.len() + 1],
    pub ttfb_sum_us: u64,
    /// The smoothed article latency, microseconds.
    pub latency_us: u64,
    /// Per-stream view of the busiest streams.
    pub stream_detail: Vec<StreamStat>,
    /// Fetched bytes and sampled microseconds per in-flight bucket of
    /// `SCALING_BUCKET` background fetches: where the fetch rate stops
    /// rising with in-flight is the knee.
    pub scaling: [(u64, u64); SCALING_BUCKETS],
}

/// Width of one in-flight bucket of the scaling table.
pub const SCALING_BUCKET: u64 = 16;
/// Buckets in the scaling table; the last collects everything above.
pub const SCALING_BUCKETS: usize = 16;

/// Upper bounds (seconds) of the open-to-first-byte histogram.
pub const TTFB_BUCKETS_S: [f64; 8] = [0.1, 0.25, 0.5, 1.0, 2.0, 5.0, 10.0, 30.0];

/// Why a prefetched article went unread.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum WasteCause {
    /// Its stream seeked away from the window.
    Seek,
    /// Its volume was closed, or its readers left.
    Close,
    /// It belonged to the open burst (head or tail probe).
    Burst,
}

/// One stream's live numbers.
#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub struct StreamStat {
    pub in_flight: u64,
    /// Bytes the reader has taken from the stream's runs.
    pub delivered_bytes: u64,
    /// Delivered bytes per second since the stream's lane was made.
    pub delivered_bps: u64,
    /// The stream's measured read rate, bytes per second (the cap's weight).
    pub rate_bps: u64,
    /// The stream's in-flight cap now.
    pub cap: u64,
    /// Its delivered rate over the sum of all listed streams' (0..=1).
    pub share: f64,
}

/// What the registry keeps of a lane, to report it.
struct LaneMeta {
    inflight: std::sync::Weak<AtomicU64>,
    delivered: std::sync::Weak<AtomicU64>,
    rate: std::sync::Weak<AtomicU64>,
    active: std::sync::Weak<AtomicBool>,
    since: std::time::Instant,
}

#[derive(Default)]
struct Counters {
    wasted_bytes: AtomicU64,
    wasted_seek_bytes: AtomicU64,
    wasted_close_bytes: AtomicU64,
    wasted_burst_bytes: AtomicU64,
    ttfb: [AtomicU64; TTFB_BUCKETS_S.len() + 1],
    ttfb_sum_us: AtomicU64,
    queued: AtomicU64,
    in_flight: AtomicU64,
    streams: AtomicU64,
    dropped: AtomicU64,
    cancelled: AtomicU64,
}

/// The shared budget. Cheap to clone; every clone is the same budget.
#[derive(Clone)]
pub(crate) struct PrefetchPool {
    permits: Arc<Semaphore>,
    capacity: usize,
    counters: Arc<Counters>,
    /// The furthest readahead window a run may grow to, in bytes.
    max_window: u64,
    /// Reads waiting on an article no prefetch has started (WI-4485).
    readers: Arc<ReadPriority>,
    /// Most articles one stream keeps in flight (`NZBVFS_STREAM_INFLIGHT`).
    stream_inflight: usize,
    /// The smallest window a sequential run is given, in bytes.
    window_floor: u64,
    /// Smoothed article fetch latency in microseconds, measured on prefetches.
    latency_us: Arc<AtomicU64>,
    /// The unloaded article latency: the low end of recent samples. Queueing
    /// behind other fetches inflates `latency_us`; slots are sized on this one,
    /// so a saturated provider is not asked for more in flight (WI-4497).
    base_latency_us: Arc<AtomicU64>,
    /// Signalled whenever a background fetch ends, for the per-stream cap.
    freed: Arc<Notify>,
    /// Open-time burst sizes in bytes: head and tail of a volume.
    burst_head: u64,
    burst_tail: u64,
    lanes: Arc<Mutex<Vec<LaneMeta>>>,
    scaling: Arc<Mutex<ScalingTable>>,
}

#[derive(Default)]
struct ScalingTable {
    last: Option<(std::time::Instant, u64)>,
    buckets: [(u64, u64); SCALING_BUCKETS],
}

/// Default open-time head burst.
pub const DEFAULT_BURST_HEAD: u64 = 32 * 1024 * 1024;
/// Default open-time tail burst (MKV cues, MP4 moov).
pub const DEFAULT_BURST_TAIL: u64 = 1024 * 1024;

/// Default most articles one stream keeps in flight.
pub const DEFAULT_STREAM_INFLIGHT: usize = 128;
/// Default floor of a sequential run's window.
pub const DEFAULT_WINDOW_FLOOR: u64 = 16 * 1024 * 1024;
/// Latency assumed before any fetch has been timed (WI-4485: ~1.3-1.8 s).
const INITIAL_LATENCY_US: u64 = 1_500_000;
/// The window covers this many times the bytes the reader consumes in one
/// article latency.
const WINDOW_SAFETY: u64 = 2;
/// In-flight slots an unmeasured stream takes while others are busy.
const UNMEASURED_CAP: u64 = 8;
/// A typical encoded article, to turn slots into bytes (~750 kB on Usenet).
pub const ARTICLE_ESTIMATE: u64 = 768 * 1024;

/// Default ceiling on a run's readahead window.
pub const DEFAULT_MAX_WINDOW: u64 = 256 * 1024 * 1024;
/// While a read waits on an article of its own, no new prefetch starts once
/// this many are in flight: the read's fetch queues behind at most this many.
pub const READ_PRIORITY_BOUND: u64 = 4;

#[derive(Default)]
struct ReadPriority {
    waiting: AtomicUsize,
    changed: Notify,
}

/// Held by a read while it fetches an article of its own. New prefetches
/// stand back (above [`READ_PRIORITY_BOUND`] in flight) until it is dropped.
pub(crate) struct ReadWait(Arc<ReadPriority>);

impl Drop for ReadWait {
    fn drop(&mut self) {
        self.0.waiting.fetch_sub(1, Ordering::SeqCst);
        self.0.changed.notify_waiters();
    }
}

impl PrefetchPool {
    /// A budget of `capacity` background fetches. `capacity` is at least 1.
    pub fn new(capacity: usize) -> Self {
        let capacity = capacity.max(1);
        PrefetchPool {
            permits: Arc::new(Semaphore::new(capacity)),
            capacity,
            counters: Arc::new(Counters::default()),
            max_window: DEFAULT_MAX_WINDOW,
            readers: Arc::new(ReadPriority::default()),
            stream_inflight: DEFAULT_STREAM_INFLIGHT,
            window_floor: DEFAULT_WINDOW_FLOOR,
            latency_us: Arc::new(AtomicU64::new(INITIAL_LATENCY_US)),
            base_latency_us: Arc::new(AtomicU64::new(INITIAL_LATENCY_US)),
            freed: Arc::new(Notify::new()),
            burst_head: DEFAULT_BURST_HEAD,
            burst_tail: DEFAULT_BURST_TAIL,
            lanes: Arc::new(Mutex::new(Vec::new())),
            scaling: Arc::new(Mutex::new(ScalingTable::default())),
        }
    }

    /// Attribute the bytes fetched since the last call (`fetched_total` is a
    /// running total) to the current in-flight bucket. Call about once a second.
    pub fn sample_scaling(&self, fetched_total: u64) {
        let now = std::time::Instant::now();
        let busy = self.counters.in_flight.load(Ordering::Relaxed);
        let mut table = self
            .scaling
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if let Some((at, total)) = table.last
            && busy > 0
        {
            let bucket = ((busy / SCALING_BUCKET) as usize).min(SCALING_BUCKETS - 1);
            table.buckets[bucket].0 += fetched_total.saturating_sub(total);
            table.buckets[bucket].1 += now.duration_since(at).as_micros() as u64;
        }
        table.last = Some((now, fetched_total));
    }

    /// Set the open-time burst sizes; `0` turns that end off.
    pub fn with_burst(mut self, head: u64, tail: u64) -> Self {
        self.burst_head = head;
        self.burst_tail = tail;
        self
    }

    pub fn burst(&self) -> (u64, u64) {
        (self.burst_head, self.burst_tail)
    }

    /// Record an open-to-first-byte time.
    pub fn record_ttfb(&self, elapsed: std::time::Duration) {
        let s = elapsed.as_secs_f64();
        let c = &self.counters;
        for (i, bound) in TTFB_BUCKETS_S.iter().enumerate() {
            if s <= *bound {
                c.ttfb[i].fetch_add(1, Ordering::Relaxed);
            }
        }
        c.ttfb[TTFB_BUCKETS_S.len()].fetch_add(1, Ordering::Relaxed);
        c.ttfb_sum_us
            .fetch_add(elapsed.as_micros() as u64, Ordering::Relaxed);
    }

    /// Count encoded bytes fetched ahead and never read, by cause.
    pub fn record_wasted_bytes(&self, cause: WasteCause, bytes: u64) {
        let c = &self.counters;
        c.wasted_bytes.fetch_add(bytes, Ordering::Relaxed);
        let by_cause = match cause {
            WasteCause::Seek => &c.wasted_seek_bytes,
            WasteCause::Close => &c.wasted_close_bytes,
            WasteCause::Burst => &c.wasted_burst_bytes,
        };
        by_cause.fetch_add(bytes, Ordering::Relaxed);
    }

    /// Cap the articles one stream keeps in flight (at least 1).
    pub fn with_stream_inflight(mut self, n: usize) -> Self {
        self.stream_inflight = n.max(1);
        self
    }

    /// Set the floor of a sequential run's window, in bytes.
    pub fn with_window_floor(mut self, bytes: u64) -> Self {
        self.window_floor = bytes;
        self
    }

    /// Fold one measured fetch into the latency estimate. Sub-20 ms samples
    /// are cache hits, not network round trips, and are ignored.
    fn record_latency(&self, sample: std::time::Duration) {
        let us = sample.as_micros() as u64;
        if us < 20_000 {
            return;
        }
        let old = self.latency_us.load(Ordering::Relaxed);
        self.latency_us.store((old * 7 + us) / 8, Ordering::Relaxed);
        // Fall to a faster sample at once; drift up very slowly (1/256) otherwise.
        let base = self.base_latency_us.load(Ordering::Relaxed);
        let base = if us < base {
            us
        } else {
            base + (us - base) / 256
        };
        self.base_latency_us.store(base, Ordering::Relaxed);
    }

    /// The window for a run reading `rate` bytes/s: rate x latency x a safety
    /// factor, never below the floor nor above the ceiling.
    pub fn window_for_rate(&self, rate: u64) -> u64 {
        let by_rate =
            (rate as u128 * self.latency_us.load(Ordering::Relaxed) as u128 * WINDOW_SAFETY as u128
                / 1_000_000) as u64;
        by_rate.max(self.window_floor).min(self.max_window)
    }

    /// The floor of a sequential run's window.
    pub fn window_floor(&self) -> u64 {
        self.window_floor.min(self.max_window)
    }

    /// One stream's in-flight cap now. With N busy streams each is
    /// guaranteed `capacity / N` slots. A stream whose measured read rate
    /// needs more (rate x latency, in articles) may take slots the other
    /// streams' rates leave unneeded, never more than it needs, so a 2160p
    /// stream gets more than a 1080p one but never starves it (WI-4497).
    fn lane_cap(&self, my_rate: u64) -> u64 {
        let rates: Vec<u64> = {
            let lanes = self
                .lanes
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            lanes
                .iter()
                .filter(|l| {
                    l.active
                        .upgrade()
                        .is_some_and(|a| a.load(Ordering::Relaxed))
                })
                .filter_map(|l| Some(l.rate.upgrade()?.load(Ordering::Relaxed)))
                .collect()
        };
        let base = (self.capacity / rates.len().max(1)).max(1) as u64;
        let latency = self.base_latency_us.load(Ordering::Relaxed);
        // Slots a stream reading at `rate` keeps busy: 1.125 latencies of
        // data. Slots beyond that add nothing a reader can use, and are
        // fetched only to be abandoned when the stream ends; a stream limited
        // by its own cap measures a low rate, so demand grows ~1.1x a round
        // until the reader, not the cap, is the limit.
        let demand = |rate: u64| -> u64 {
            if rate == 0 {
                return base;
            }
            let bytes = rate as u128 * latency as u128 * 9 / 8 / 1_000_000;
            (bytes / ARTICLE_ESTIMATE as u128) as u64 + 1
        };
        let surplus: u64 = rates.iter().map(|r| base.saturating_sub(demand(*r))).sum();
        let mine = demand(my_rate);
        let cap = if rates.len() <= 1 {
            // Alone, a stream may use the whole budget.
            base
        } else if my_rate == 0 {
            // Unmeasured: ramp, don't flood, while other streams are busy.
            base.min(UNMEASURED_CAP)
        } else {
            mine.min(base + mine.saturating_sub(base).min(surplus))
        };
        cap.min(self.stream_inflight as u64).max(1)
    }

    /// Set the readahead window ceiling, in bytes (at least one MiB).
    pub fn with_max_window(mut self, bytes: u64) -> Self {
        self.max_window = bytes.max(1024 * 1024);
        self
    }

    pub fn max_window(&self) -> u64 {
        self.max_window
    }

    /// A read is about to fetch an article no prefetch has started: give it
    /// priority over new prefetches until the guard drops.
    pub fn read_wait(&self) -> ReadWait {
        self.readers.waiting.fetch_add(1, Ordering::SeqCst);
        ReadWait(self.readers.clone())
    }

    pub fn stats(&self) -> PrefetchStats {
        let c = &self.counters;
        PrefetchStats {
            capacity: self.capacity as u64,
            queued: c.queued.load(Ordering::Relaxed),
            in_flight: c.in_flight.load(Ordering::Relaxed),
            streams: c.streams.load(Ordering::Relaxed),
            dropped: c.dropped.load(Ordering::Relaxed),
            cancelled: c.cancelled.load(Ordering::Relaxed),
            wasted_bytes: c.wasted_bytes.load(Ordering::Relaxed),
            wasted_seek_bytes: c.wasted_seek_bytes.load(Ordering::Relaxed),
            wasted_close_bytes: c.wasted_close_bytes.load(Ordering::Relaxed),
            wasted_burst_bytes: c.wasted_burst_bytes.load(Ordering::Relaxed),
            ttfb_buckets: std::array::from_fn(|i| c.ttfb[i].load(Ordering::Relaxed)),
            ttfb_sum_us: c.ttfb_sum_us.load(Ordering::Relaxed),
            latency_us: self.latency_us.load(Ordering::Relaxed),
            stream_detail: self.stream_detail(),
            scaling: self
                .scaling
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .buckets,
        }
    }

    fn stream_detail(&self) -> Vec<StreamStat> {
        let mut lanes = self
            .lanes
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        lanes.retain(|l| l.inflight.strong_count() > 0);
        let rows: Vec<(StreamStat, u64)> = lanes
            .iter()
            .filter_map(|l| {
                let inflight = l.inflight.upgrade()?.load(Ordering::Relaxed);
                let delivered = l.delivered.upgrade()?.load(Ordering::Relaxed);
                let rate = l.rate.upgrade()?.load(Ordering::Relaxed);
                let secs = l.since.elapsed().as_secs_f64().max(0.001);
                let stat = StreamStat {
                    in_flight: inflight,
                    delivered_bytes: delivered,
                    delivered_bps: (delivered as f64 / secs) as u64,
                    rate_bps: rate,
                    cap: 0,
                    share: 0.0,
                };
                Some((stat, rate))
            })
            .filter(|(s, _)| s.in_flight > 0 || s.delivered_bytes > 0)
            .collect();
        drop(lanes);
        let total: u64 = rows.iter().map(|(s, _)| s.delivered_bps).sum();
        let mut out: Vec<StreamStat> = rows
            .into_iter()
            .map(|(mut s, rate)| {
                s.cap = self.lane_cap(rate);
                s.share = if total == 0 {
                    0.0
                } else {
                    s.delivered_bps as f64 / total as f64
                };
                s
            })
            .collect();
        out.sort_by_key(|s| std::cmp::Reverse(s.in_flight));
        out.truncate(16);
        out
    }

    /// A new, empty lane for one stream.
    pub fn lane(&self) -> Lane {
        let state = LaneState::default();
        let delivered = Arc::new(AtomicU64::new(0));
        let rate = state.rate.clone();
        let active = state.active.clone();
        let mut lanes = self
            .lanes
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        // Prune dead lanes here too, so the list stays bounded without a
        // /metrics scrape.
        lanes.retain(|l| l.inflight.strong_count() > 0);
        lanes.push(LaneMeta {
            inflight: Arc::downgrade(&state.inflight),
            delivered: Arc::downgrade(&delivered),
            rate: Arc::downgrade(&rate),
            active: Arc::downgrade(&active),
            since: std::time::Instant::now(),
        });
        drop(lanes);
        Lane {
            pool: self.clone(),
            state: Arc::new(Mutex::new(state)),
            delivered,
        }
    }
}

#[derive(Default)]
struct LaneState {
    /// Planned fetches by article index; the lowest index, the one nearest
    /// the reader, starts first.
    jobs: BTreeMap<(u8, usize), (MessageId, SizeHint)>,
    /// A feeder task is running for this lane.
    feeding: bool,
    /// Fetches this lane has started and may still be running. A seek aborts
    /// them: their articles belong to the position the reader left.
    running: Vec<(u8, AbortHandle)>,
    /// Fetches this lane has in flight now.
    inflight: Arc<AtomicU64>,
    /// The stream's measured read rate, bytes per second (0 = not measured).
    rate: Arc<AtomicU64>,
    /// Mirrors `feeding`, for the pool's fair-share count.
    active: Arc<AtomicBool>,
}

/// One started background fetch. Dropping it, whether the fetch finished or
/// its task was aborted, returns the in-flight count and the budget permit.
struct Flight {
    counters: Arc<Counters>,
    lane_inflight: Arc<AtomicU64>,
    freed: Arc<Notify>,
    _permit: OwnedSemaphorePermit,
}

impl Drop for Flight {
    fn drop(&mut self) {
        self.counters.in_flight.fetch_sub(1, Ordering::Relaxed);
        self.lane_inflight.fetch_sub(1, Ordering::Relaxed);
        self.freed.notify_waiters();
    }
}

/// Queue class of the open burst's tail (a few articles, spared by a seek).
pub const CLASS_BURST: u8 = 0;
/// Queue class of the open burst's head; a seek drops it like any readahead.
pub const CLASS_HEAD: u8 = 1;
/// Queue class of ordinary readahead.
pub const CLASS_STREAM: u8 = 2;

/// One stream's queue of planned fetches.
pub(crate) struct Lane {
    pool: PrefetchPool,
    state: Arc<Mutex<LaneState>>,
    /// Bytes the reader has taken from this stream.
    delivered: Arc<AtomicU64>,
}

/// The lane state survives a panic elsewhere: it holds only a queue and a
/// flag, both valid after any partial update.
fn lock(state: &Mutex<LaneState>) -> MutexGuard<'_, LaneState> {
    state
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

impl Lane {
    /// The reader took `bytes` more from this stream.
    pub fn delivered(&self, bytes: u64) {
        self.delivered.fetch_add(bytes, Ordering::Relaxed);
    }

    /// The stream's measured read rate, bytes per second: its fair-share weight.
    pub fn set_rate(&self, bytes_per_second: u64) {
        lock(&self.state)
            .rate
            .store(bytes_per_second, Ordering::Relaxed);
    }

    /// This stream's share of the fetch budget in bytes of readahead: the
    /// window it can use without queueing behind its own cap.
    pub fn share_bytes(&self) -> u64 {
        if self.pool.counters.streams.load(Ordering::Relaxed) <= 1 {
            return u64::MAX;
        }
        let rate = lock(&self.state).rate.load(Ordering::Relaxed);
        self.pool.lane_cap(rate) * ARTICLE_ESTIMATE
    }

    /// Queue `job`, starting the lane's feeder on `runtime` if it is idle.
    pub fn push<S: ByteSource>(
        &self,
        index: usize,
        job: (MessageId, SizeHint),
        source: &Arc<S>,
        runtime: &tokio::runtime::Handle,
    ) {
        self.push_class(CLASS_STREAM, index, job, source, runtime);
    }

    /// Queue `job` in `class`; every job of a lower class starts first.
    pub fn push_class<S: ByteSource>(
        &self,
        class: u8,
        index: usize,
        job: (MessageId, SizeHint),
        source: &Arc<S>,
        runtime: &tokio::runtime::Handle,
    ) {
        let mut state = lock(&self.state);
        if state.jobs.insert((class, index), job).is_none() {
            self.pool.counters.queued.fetch_add(1, Ordering::Relaxed);
        }
        if !state.feeding {
            state.feeding = true;
            state.active.store(true, Ordering::Relaxed);
            self.pool.counters.streams.fetch_add(1, Ordering::Relaxed);
            runtime.spawn(feed(self.pool.clone(), self.state.clone(), source.clone()));
        }
    }

    /// The stream has moved on: drop every planned fetch not yet started, and
    /// abort the ones already running. Those were for the old position; left
    /// running, they hold connections the read at the new position is queued
    /// behind (a cold seek read took 5-7 s on the bench, WI-4457).
    pub fn clear(&self) {
        self.clear_where(false);
    }

    /// Like [`Self::clear`], but the open burst goes too: the volume is closed.
    pub fn clear_all(&self) {
        self.clear_where(true);
    }

    /// The open-time burst is bounded and wanted by the reader's next probe
    /// (a player reads the head, then the tail), so a seek spares it.
    fn clear_where(&self, all: bool) {
        let mut state = lock(&self.state);
        let before = state.jobs.len() as u64;
        if all {
            state.jobs.clear();
        } else {
            state.jobs.retain(|key, _| key.0 == CLASS_BURST);
        }
        let dropped = before - state.jobs.len() as u64;
        let counters = &self.pool.counters;
        counters.queued.fetch_sub(dropped, Ordering::Relaxed);
        counters.dropped.fetch_add(dropped, Ordering::Relaxed);
        let mut cancelled = 0u64;
        let mut kept = Vec::new();
        for (class, handle) in state.running.drain(..) {
            if handle.is_finished() {
                continue;
            }
            if !all && class == CLASS_BURST {
                kept.push((class, handle));
            } else {
                handle.abort();
                cancelled += 1;
            }
        }
        state.running = kept;
        counters.cancelled.fetch_add(cancelled, Ordering::Relaxed);
    }
}

/// A closed volume's lane stops taking turns from live streams: what it
/// still holds is dropped, and its feeder exits at its next look.
impl Drop for Lane {
    fn drop(&mut self) {
        self.clear_all();
    }
}

/// Start the lane's fetches one permit at a time, until it is empty.
async fn feed<S: ByteSource>(pool: PrefetchPool, state: Arc<Mutex<LaneState>>, source: Arc<S>) {
    let counters = pool.counters.clone();
    loop {
        // An empty lane leaves at once rather than taking a turn in the
        // permit queue for nothing.
        {
            let mut state = lock(&state);
            if state.jobs.is_empty() {
                state.feeding = false;
                state.active.store(false, Ordering::Relaxed);
                counters.streams.fetch_sub(1, Ordering::Relaxed);
                return;
            }
        }
        // Stay within this stream's cap: its own limit, or its fair share.
        let (lane_inflight, lane_rate) = {
            let state = lock(&state);
            (state.inflight.clone(), state.rate.clone())
        };
        loop {
            let freed = pool.freed.notified();
            tokio::pin!(freed);
            freed.as_mut().enable();
            if lane_inflight.load(Ordering::Relaxed)
                < pool.lane_cap(lane_rate.load(Ordering::Relaxed))
            {
                break;
            }
            // A seek that emptied the lane meanwhile ends the wait.
            if lock(&state).jobs.is_empty() {
                break;
            }
            let _ = tokio::time::timeout(std::time::Duration::from_millis(250), freed).await;
        }
        // Wait for the permit first and take the job after, so a seek that
        // cleared the lane meanwhile spends nothing. The semaphore is never
        // closed; if it were, the lane would simply stop.
        let permit = pool.permits.clone().acquire_owned().await.ok();
        // A read waiting on an article of its own goes first: stand back
        // while it waits and the budget already has the bound in flight.
        loop {
            let changed = pool.readers.changed.notified();
            tokio::pin!(changed);
            changed.as_mut().enable();
            // The open burst is small and the reader needs it: never held back.
            let burst_next = lock(&state)
                .jobs
                .first_key_value()
                .is_none_or(|(key, _)| key.0 == CLASS_BURST);
            if burst_next
                || pool.readers.waiting.load(Ordering::SeqCst) == 0
                || counters.in_flight.load(Ordering::Relaxed) < READ_PRIORITY_BOUND
            {
                break;
            }
            changed.await;
        }
        // Take the job and start its fetch under one lock: a seek that clears
        // the lane either sees this fetch in `running` and aborts it, or runs
        // before the job is taken and the job is never started.
        let mut state = lock(&state);
        let job = match permit {
            Some(permit) => state
                .jobs
                .pop_first()
                .map(|(key, job)| (key.0, job, permit)),
            None => None,
        };
        let Some((class, (id, hint), permit)) = job else {
            let left = state.jobs.len() as u64;
            state.jobs.clear();
            state.feeding = false;
            state.active.store(false, Ordering::Relaxed);
            counters.queued.fetch_sub(left, Ordering::Relaxed);
            counters.streams.fetch_sub(1, Ordering::Relaxed);
            return;
        };
        counters.queued.fetch_sub(1, Ordering::Relaxed);
        counters.in_flight.fetch_add(1, Ordering::Relaxed);
        nzbvfs_article::telemetry::global().readahead_segment_consumed();
        state.inflight.fetch_add(1, Ordering::Relaxed);
        let flight = Flight {
            counters: counters.clone(),
            lane_inflight: state.inflight.clone(),
            freed: pool.freed.clone(),
            _permit: permit,
        };
        let source = source.clone();
        let timing = pool.clone();
        let handle = tokio::spawn(async move {
            // The flight lives in the task, so an abort drops it as well as a
            // finished fetch does. The result lands in the cache; a failure is
            // retried, with repair, by the read that needs the article.
            let _flight = flight;
            let started = tokio::time::Instant::now();
            if source.fetch(&id, hint).await.is_ok() {
                timing.record_latency(started.elapsed());
            }
        });
        state.running.retain(|(_, running)| !running.is_finished());
        state.running.push((class, handle.abort_handle()));
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::source::{ArticleError, ArticleSource, Decoded};
    use nzbvfs_article::Presence;
    use std::sync::atomic::AtomicUsize;
    use std::time::Duration;

    /// A source whose fetches never finish, so each started fetch stays in
    /// flight until its task is aborted.
    #[derive(Default)]
    struct Hanging {
        started: AtomicUsize,
    }

    impl ArticleSource for Hanging {
        async fn fetch(&self, _id: &MessageId, _hint: SizeHint) -> Result<Decoded, ArticleError> {
            self.started.fetch_add(1, Ordering::SeqCst);
            std::future::pending::<()>().await;
            unreachable!("a hanging fetch is only ever aborted")
        }

        async fn exists(&self, _id: &MessageId) -> Presence {
            Presence::Present
        }
    }

    fn job(n: usize) -> (usize, (MessageId, SizeHint)) {
        (
            n,
            (
                MessageId::new(format!("p{n}@prefetch.test")),
                SizeHint::default(),
            ),
        )
    }

    /// Poll `ready` every 5 ms for up to 2 s, then fail.
    async fn settle(ready: impl Fn() -> bool) {
        for _ in 0..400 {
            if ready() {
                return;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        panic!("the lane did not settle within 2 s");
    }

    /// Opening and dropping many lanes keeps the registry bounded, with no
    /// metrics scrape to prune it.
    #[tokio::test]
    async fn dead_lanes_are_pruned_without_a_scrape() {
        let pool = PrefetchPool::new(2);
        for _ in 0..1000 {
            drop(pool.lane());
        }
        let len = pool.lanes.lock().unwrap().len();
        assert!(len <= 1, "{len} lane entries kept");
    }

    /// Aborting a lane's running fetches gives their permits back and drops
    /// the in-flight count to zero; the planned fetch that never started is
    /// dropped, not run.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn abort_returns_the_permits_and_the_in_flight_count() {
        const CAPACITY: usize = 2;
        let source = Arc::new(Hanging::default());
        let pool = PrefetchPool::new(CAPACITY);
        let lane = pool.lane();
        let runtime = tokio::runtime::Handle::current();
        // Three planned fetches against two permits: two start, one waits.
        for n in 0..3 {
            {
                let (i, j) = job(n);
                lane.push(i, j, &source, &runtime);
            }
        }
        settle(|| pool.stats().in_flight == CAPACITY as u64).await;
        assert_eq!(pool.permits.available_permits(), 0);
        assert_eq!(pool.stats().queued, 1);

        lane.clear();
        settle(|| {
            let s = pool.stats();
            s.in_flight == 0 && s.streams == 0
        })
        .await;
        let stats = pool.stats();
        assert_eq!(pool.permits.available_permits(), CAPACITY, "{stats:?}");
        assert_eq!(stats.cancelled, CAPACITY as u64, "{stats:?}");
        assert_eq!((stats.queued, stats.dropped), (0, 1), "{stats:?}");
        assert_eq!(source.started.load(Ordering::SeqCst), CAPACITY);
    }

    /// Dropping a lane, as a closed volume does, aborts its running fetches
    /// and returns their permits.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn dropping_a_lane_aborts_its_running_fetches() {
        const CAPACITY: usize = 2;
        let source = Arc::new(Hanging::default());
        let pool = PrefetchPool::new(CAPACITY);
        let lane = pool.lane();
        let runtime = tokio::runtime::Handle::current();
        for n in 0..CAPACITY {
            {
                let (i, j) = job(n);
                lane.push(i, j, &source, &runtime);
            }
        }
        settle(|| pool.stats().in_flight == CAPACITY as u64).await;

        drop(lane);
        settle(|| {
            let s = pool.stats();
            s.in_flight == 0 && s.streams == 0
        })
        .await;
        let stats = pool.stats();
        assert_eq!(pool.permits.available_permits(), CAPACITY, "{stats:?}");
        assert_eq!(stats.cancelled, CAPACITY as u64, "{stats:?}");
    }

    /// A source that answers after a fixed delay, noting the order of starts.
    #[derive(Default)]
    struct Timed {
        started: std::sync::Mutex<Vec<String>>,
    }

    impl ArticleSource for Timed {
        async fn fetch(&self, id: &MessageId, _hint: SizeHint) -> Result<Decoded, ArticleError> {
            self.started.lock().unwrap().push(id.as_str().to_string());
            tokio::time::sleep(Duration::from_millis(150)).await;
            Ok(Decoded {
                begin: 0,
                end: 1,
                data: bytes::Bytes::from_static(b"x"),
                crc_ok: Some(true),
                meta: Default::default(),
            })
        }

        async fn exists(&self, _id: &MessageId) -> Presence {
            Presence::Present
        }
    }

    /// WI-4485 item 2: the lowest article index, the one nearest the reader,
    /// starts first whatever order the plans arrive in.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn the_nearest_article_starts_first() {
        let source = Arc::new(Timed::default());
        let pool = PrefetchPool::new(1);
        let lane = pool.lane();
        let runtime = tokio::runtime::Handle::current();
        // Hold the only permit so the pushes queue up before any starts.
        let held = pool.permits.clone().acquire_owned().await.unwrap();
        for n in [9, 3, 5, 1] {
            let (i, j) = job(n);
            lane.push(i, j, &source, &runtime);
        }
        drop(held);
        settle(|| source.started.lock().unwrap().len() == 4).await;
        let order = source.started.lock().unwrap().clone();
        assert_eq!(
            order,
            [
                "<p1@prefetch.test>",
                "<p3@prefetch.test>",
                "<p5@prefetch.test>",
                "<p9@prefetch.test>"
            ]
        );
    }

    /// WI-4485 item 2: while a read waits on an article of its own, no new
    /// prefetch starts once `READ_PRIORITY_BOUND` are in flight, so the read
    /// queues behind a bounded number. They resume when the read is done.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_waiting_read_bounds_the_prefetches_ahead_of_it() {
        let source = Arc::new(Timed::default());
        let pool = PrefetchPool::new(32);
        let lane = pool.lane();
        let runtime = tokio::runtime::Handle::current();
        let guard = pool.read_wait();
        for n in 0..40 {
            let (i, j) = job(n);
            lane.push(i, j, &source, &runtime);
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
        let started = source.started.lock().unwrap().len() as u64;
        assert!(
            started <= READ_PRIORITY_BOUND,
            "{started} prefetches started while a read waited"
        );
        drop(guard);
        settle(|| source.started.lock().unwrap().len() == 40).await;
    }
}
