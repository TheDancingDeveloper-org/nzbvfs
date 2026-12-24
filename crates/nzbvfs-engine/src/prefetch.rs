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

use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};

use nzbvfs_article::priority::FetchClass;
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
    ctl: std::sync::Weak<AtomicU64>,
    active: std::sync::Weak<AtomicBool>,
    since: std::time::Instant,
    behind: std::sync::Weak<AtomicBool>,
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
    /// Permits of their own for lanes behind the streams (WI-6419): their
    /// fetches wait in the priority wrapper holding one, so they must not
    /// hold the ones a requested stream needs.
    behind: [Arc<Semaphore>; 2],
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
    /// The last `LATENCY_WINDOW` timed samples, from which `base_latency_us`
    /// is taken as a low percentile: a few fast samples (a joined fetch, a
    /// proxy cache hit) cannot pull it down, and old ones expire.
    recent_us: Arc<Mutex<std::collections::VecDeque<u64>>>,
    /// Hard floor of in-flight articles per active stream
    /// (`NZBVFS_STREAM_MIN_INFLIGHT`); no estimate can push a stream below it.
    min_inflight: u64,
    /// Seconds of a stream's read rate its buffer ahead is steered to hold
    /// (`NZBVFS_STREAM_BUFFER_SECS`).
    buffer_secs: u64,
    /// Signalled whenever a background fetch ends, for the per-stream cap.
    freed: Arc<Notify>,
    /// Open-time burst sizes in bytes: head and tail of a volume.
    burst_head: u64,
    burst_tail: u64,
    /// WI-4503: the head burst starts at the first read's offset, not at 0,
    /// and the tail burst is capped at [`FAIR_BURST_TAIL`].
    burst_at_read: bool,
    /// WI-4504: articles of an open's startup set (the read's own plus this
    /// many after it) that are urgent; the rest of the burst is read-ahead.
    /// 0 = off, the whole burst is urgent.
    startup_articles: usize,
    /// Open order of the lanes whose startup jobs have not all started.
    startup_open: Arc<Mutex<(u64, BTreeSet<u64>)>>,
    startup_changed: Arc<Notify>,
    lanes: Arc<Mutex<Vec<LaneMeta>>>,
    scaling: Arc<Mutex<ScalingTable>>,
    /// `false` reproduces the scheduling before WI-4497 (no per-stream cap,
    /// no share-limited window). Set by `NZBVFS_FAIR_SHARE` in the binary.
    fair_share: bool,
}

#[derive(Default)]
struct ScalingTable {
    last: Option<(std::time::Instant, u64)>,
    buckets: [(u64, u64); SCALING_BUCKETS],
}

/// Default open-time head burst.
pub const DEFAULT_BURST_HEAD: u64 = 32 * 1024 * 1024;
/// Default open-time tail burst (MKV cues, MP4 moov).
///
/// This is the pre-WI-4497 value and what runs with the fair-share flag off;
/// the fair-share scheduler uses [`FAIR_BURST_TAIL`].
pub const DEFAULT_BURST_TAIL: u64 = 4 * 1024 * 1024;
/// Open-time tail burst with the fair-share scheduler on (WI-4497).
pub const FAIR_BURST_TAIL: u64 = 1024 * 1024;

/// Default most articles one stream keeps in flight.
pub const DEFAULT_STREAM_INFLIGHT: usize = 128;
/// Default floor of a sequential run's window.
pub const DEFAULT_WINDOW_FLOOR: u64 = 64 * 1024 * 1024;
/// Latency assumed before any fetch has been timed (WI-4485: ~1.3-1.8 s).
const INITIAL_LATENCY_US: u64 = 1_500_000;
/// The window covers this many times the bytes the reader consumes in one
/// article latency.
/// Pre-WI-4497 value, in force with the fair-share flag off.
const WINDOW_SAFETY: u64 = 3;
/// The factor with the fair-share scheduler on (WI-4497).
const FAIR_WINDOW_SAFETY: u64 = 2;
/// Default hard floor of in-flight articles per active stream.
pub const DEFAULT_MIN_INFLIGHT: u64 = 4;
/// Default seconds of read rate a stream's buffer ahead is steered to hold.
pub const DEFAULT_BUFFER_SECS: u64 = 10;

fn env_u64(name: &str, default: u64) -> u64 {
    std::env::var(name)
        .ok()
        .and_then(|v| v.trim().parse().ok())
        .unwrap_or(default)
}

/// Samples kept for the base latency estimate.
const LATENCY_WINDOW: usize = 512;
/// Fewest samples before the base latency leaves its initial value.
const LATENCY_MIN_SAMPLES: usize = 8;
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
            behind: std::array::from_fn(|_| Arc::new(Semaphore::new(capacity))),
            capacity,
            counters: Arc::new(Counters::default()),
            max_window: DEFAULT_MAX_WINDOW,
            readers: Arc::new(ReadPriority::default()),
            stream_inflight: DEFAULT_STREAM_INFLIGHT,
            window_floor: DEFAULT_WINDOW_FLOOR,
            latency_us: Arc::new(AtomicU64::new(INITIAL_LATENCY_US)),
            base_latency_us: Arc::new(AtomicU64::new(INITIAL_LATENCY_US)),
            recent_us: Arc::new(Mutex::new(std::collections::VecDeque::new())),
            min_inflight: env_u64("NZBVFS_STREAM_MIN_INFLIGHT", DEFAULT_MIN_INFLIGHT).max(1),
            buffer_secs: env_u64("NZBVFS_STREAM_BUFFER_SECS", DEFAULT_BUFFER_SECS).max(1),
            freed: Arc::new(Notify::new()),
            burst_head: DEFAULT_BURST_HEAD,
            burst_tail: FAIR_BURST_TAIL,
            burst_at_read: false,
            startup_articles: 0,
            startup_open: Arc::new(Mutex::new((0, BTreeSet::new()))),
            startup_changed: Arc::new(Notify::new()),
            lanes: Arc::new(Mutex::new(Vec::new())),
            scaling: Arc::new(Mutex::new(ScalingTable::default())),
            fair_share: true,
        }
    }

    /// Test only: turn the fair-share scheduling off (the pre-WI-4497 baseline).
    #[cfg(test)]
    pub fn without_fair_share(mut self) -> Self {
        self.fair_share = false;
        self
    }

    /// Choose the scheduler: `true` is the WI-4497 fair share, `false` the
    /// pre-WI-4497 per-stream cap only.
    #[cfg(test)]
    pub(crate) fn set_streams_for_test(&self, n: u64) {
        self.counters.streams.store(n, Ordering::Relaxed);
    }

    pub fn with_fair_share(mut self, on: bool) -> Self {
        self.fair_share = on;
        // Move the tail burst only while it is still the other mode's default.
        let (from, to) = if on {
            (DEFAULT_BURST_TAIL, FAIR_BURST_TAIL)
        } else {
            (FAIR_BURST_TAIL, DEFAULT_BURST_TAIL)
        };
        if self.burst_tail == from {
            self.burst_tail = to;
        }
        self
    }

    /// Whether the fair-share scheduler is on.
    pub fn fair_share(&self) -> bool {
        self.fair_share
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

    /// Place the head burst at the first read's offset and keep the tail
    /// burst small (WI-4503). Off is the head-of-file burst.
    pub fn with_burst_at_read(mut self, on: bool) -> Self {
        self.burst_at_read = on;
        self
    }

    /// WI-4504: only the first `articles` of an open's burst are urgent, oldest
    /// open first; the rest is read-ahead. `0` is off.
    pub fn with_startup_articles(mut self, articles: usize) -> Self {
        self.startup_articles = articles;
        self
    }

    /// The startup set size (0 = off).
    pub fn startup_articles(&self) -> usize {
        self.startup_articles
    }

    pub fn burst_at_read(&self) -> bool {
        self.burst_at_read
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
        // The base is the fastest sample of a sliding window that is not an
        // outlier far below the typical one: a single-flight join or a proxy
        // cache hit (which the source does not flag) is under an eighth of
        // the median and is skipped, while queueing only raises samples. Old
        // samples expire, so it follows a genuine change within
        // `LATENCY_WINDOW` fetches.
        let mut recent = self
            .recent_us
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if recent.len() == LATENCY_WINDOW {
            recent.pop_front();
        }
        recent.push_back(us);
        if recent.len() < LATENCY_MIN_SAMPLES {
            return;
        }
        let mut sorted: Vec<u64> = recent.iter().copied().collect();
        drop(recent);
        sorted.sort_unstable();
        let floor = sorted[sorted.len() / 2] / 8;
        let base = sorted.iter().copied().find(|v| *v >= floor).unwrap_or(us);
        self.base_latency_us.store(base, Ordering::Relaxed);
    }

    /// The window for a run reading `rate` bytes/s: rate x latency x a safety
    /// factor, never below the floor nor above the ceiling.
    pub fn window_for_rate(&self, rate: u64) -> u64 {
        let safety = if self.fair_share {
            FAIR_WINDOW_SAFETY
        } else {
            WINDOW_SAFETY
        };
        let by_rate =
            (rate as u128 * self.latency_us.load(Ordering::Relaxed) as u128 * safety as u128
                / 1_000_000) as u64;
        by_rate.max(self.window_floor).min(self.max_window)
    }

    /// The floor of a sequential run's window.
    pub fn window_floor(&self) -> u64 {
        self.window_floor.min(self.max_window)
    }

    /// One stream's in-flight cap now: a weighted max-min (water-filling)
    /// split of the budget over the busy streams. Each stream *demands* what
    /// its buffer loop asks for (`ctl`, see [`Self::adjust`]); a stream that
    /// demands less than its share leaves the rest to the others, so no slot
    /// idles while a stream could use it, and a stream that demands more is
    /// held to its share, weighted by its measured read rate. An unmeasured
    /// stream demands everything until its rate is known. A hard floor
    /// (`min_inflight`) holds whatever the estimates say (WI-4497).
    fn lane_cap(&self, ctl: &Arc<AtomicU64>) -> u64 {
        if !self.fair_share {
            // Exactly the pre-WI-4497 cap (63287433).
            // Lanes behind the streams (WI-6419) take no share from a stream.
            let mut behind = 0;
            let lanes = self
                .lanes
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            let mine_behind = lanes.iter().any(|l| {
                l.ctl.upgrade().is_some_and(|c| Arc::ptr_eq(&c, ctl))
                    && l.behind
                        .upgrade()
                        .is_some_and(|b| b.load(Ordering::Relaxed))
            });
            if !mine_behind {
                behind = lanes
                    .iter()
                    .filter(|l| {
                        l.active
                            .upgrade()
                            .is_some_and(|a| a.load(Ordering::Relaxed))
                            && l.behind
                                .upgrade()
                                .is_some_and(|b| b.load(Ordering::Relaxed))
                    })
                    .count() as u64;
            }
            drop(lanes);
            let streams = self
                .counters
                .streams
                .load(Ordering::Relaxed)
                .saturating_sub(behind)
                .max(1) as usize;
            return self.stream_inflight.min((self.capacity / streams).max(1)) as u64;
        }
        let capacity = self.capacity as u64;
        let mut rows: Vec<(u64, u64)> = Vec::new();
        let mut me = None;
        {
            let lanes = self
                .lanes
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            for l in lanes.iter() {
                let (Some(c), Some(r)) = (l.ctl.upgrade(), l.rate.upgrade()) else {
                    continue;
                };
                let mine = Arc::ptr_eq(&c, ctl);
                let busy = l
                    .active
                    .upgrade()
                    .is_some_and(|a| a.load(Ordering::Relaxed))
                    && !l
                        .behind
                        .upgrade()
                        .is_some_and(|b| b.load(Ordering::Relaxed));
                if !busy && !mine {
                    continue;
                }
                if mine {
                    me = Some(rows.len());
                }
                rows.push((c.load(Ordering::Relaxed), r.load(Ordering::Relaxed)));
            }
        }
        let me = me.unwrap_or_else(|| {
            rows.push((ctl.load(Ordering::Relaxed), 0));
            rows.len() - 1
        });
        let cap = if rows.len() <= 1 {
            // Alone, a stream may use the whole budget.
            capacity
        } else {
            let measured: Vec<f64> = rows
                .iter()
                .filter(|(_, r)| *r > 0)
                .map(|(_, r)| *r as f64)
                .collect();
            let mean = if measured.is_empty() {
                1.0
            } else {
                measured.iter().sum::<f64>() / measured.len() as f64
            };
            // Weighted by read rate, within a factor of two of the mean so a
            // share cannot feed on itself.
            let weights: Vec<f64> = rows
                .iter()
                .map(|(_, r)| {
                    if *r == 0 {
                        1.0
                    } else {
                        (*r as f64 / mean).clamp(0.5, 2.0)
                    }
                })
                .collect();
            let demands: Vec<u64> = rows
                .iter()
                .map(|(c, _)| if *c == 0 { capacity } else { *c })
                .collect();
            weighted_fill(&demands, &weights, capacity)[me]
        };
        cap.min(self.stream_inflight as u64).max(self.min_inflight)
    }

    /// Slots that refill a stream's buffer target from empty within about one
    /// article time: the target in articles. Its floor while below target.
    fn refill_slots(&self, rate: u64) -> u64 {
        rate.saturating_mul(self.buffer_secs) / ARTICLE_ESTIMATE + 1
    }

    /// Closed-loop demand (Little's law): steer a stream's in-flight target
    /// so the bytes fetched and not yet read stay near `buffer_secs` of its
    /// read rate. Below the target the demand doubles per delivery, and never
    /// sits under what refills the target in about one article time; above it
    /// it gives back one slot at a time, so a slow provider ends up with more
    /// in flight by itself. The latency estimate only seeds the first value.
    /// What the stream is actually granted is [`Self::lane_cap`]'s business.
    fn adjust(&self, rate: u64, ready: u64, ctl: &AtomicU64) {
        if rate == 0 {
            return;
        }
        let ceiling = (self.capacity as u64).max(self.min_inflight);
        let mut cur = ctl.load(Ordering::Relaxed);
        if cur == 0 {
            let hint = rate as u128 * self.base_latency_us.load(Ordering::Relaxed) as u128 * 9
                / 8
                / 1_000_000
                / ARTICLE_ESTIMATE as u128;
            cur = (hint as u64 + 1).clamp(self.min_inflight, ceiling);
        }
        let target = rate.saturating_mul(self.buffer_secs);
        if ready < target {
            cur = cur.saturating_mul(2).max(self.refill_slots(rate));
        } else if ready > target.saturating_add(ARTICLE_ESTIMATE) {
            cur = cur.saturating_sub(1);
        }
        ctl.store(cur.clamp(self.min_inflight, ceiling), Ordering::Relaxed);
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
        let rows: Vec<(StreamStat, Arc<AtomicU64>)> = lanes
            .iter()
            .filter_map(|l| {
                let inflight = l.inflight.upgrade()?.load(Ordering::Relaxed);
                let delivered = l.delivered.upgrade()?.load(Ordering::Relaxed);
                let rate = l.rate.upgrade()?.load(Ordering::Relaxed);
                let ctl = l.ctl.upgrade()?;
                let secs = l.since.elapsed().as_secs_f64().max(0.001);
                let stat = StreamStat {
                    in_flight: inflight,
                    delivered_bytes: delivered,
                    delivered_bps: (delivered as f64 / secs) as u64,
                    rate_bps: rate,
                    cap: 0,
                    share: 0.0,
                };
                Some((stat, ctl))
            })
            .filter(|(s, _)| s.in_flight > 0 || s.delivered_bytes > 0)
            .collect();
        drop(lanes);
        let total: u64 = rows.iter().map(|(s, _)| s.delivered_bps).sum();
        let mut out: Vec<StreamStat> = rows
            .into_iter()
            .map(|(mut s, ctl)| {
                s.cap = self.lane_cap(&ctl);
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

    /// The semaphore a lane of this speculation class draws from.
    fn budget(&self, class: Option<FetchClass>) -> &Arc<Semaphore> {
        match class {
            Some(FetchClass::Intake) => &self.behind[0],
            Some(FetchClass::Background) => &self.behind[1],
            _ => &self.permits,
        }
    }

    /// Take a lane out of the startup queue once it has no startup job left.
    fn settle_startup(&self, state: &mut LaneState) {
        if state.jobs.keys().any(|key| key.0 == CLASS_STARTUP) {
            return;
        }
        if let Some(seq) = state.open_seq.take() {
            self.startup_open
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .1
                .remove(&seq);
            self.startup_changed.notify_waiters();
        }
    }

    /// A new, empty lane for one stream.
    pub fn lane(&self) -> Lane {
        let state = LaneState::default();
        let delivered = Arc::new(AtomicU64::new(0));
        let rate = state.rate.clone();
        let active = state.active.clone();
        let behind = state.behind.clone();
        let ctl = state.ctl.clone();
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
            ctl: Arc::downgrade(&ctl),
            active: Arc::downgrade(&active),
            behind: Arc::downgrade(&behind),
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

/// Split `capacity` slots over streams that each want at most `demands[i]`,
/// in proportion to `weights[i]` (max-min fairness): a stream wanting less
/// than its proportional share gets what it wants and the rest is shared out
/// again among the others. Rounds up, so no slot is left unclaimed.
fn weighted_fill(demands: &[u64], weights: &[f64], capacity: u64) -> Vec<u64> {
    let mut out = vec![0u64; demands.len()];
    let mut open: Vec<usize> = (0..demands.len()).collect();
    let mut remaining = capacity as f64;
    while !open.is_empty() {
        let wsum: f64 = open.iter().map(|&i| weights[i]).sum();
        let level = remaining.max(0.0) / wsum;
        let (done, rest): (Vec<usize>, Vec<usize>) = open
            .iter()
            .partition(|&&i| demands[i] as f64 <= weights[i] * level);
        if done.is_empty() {
            for &i in &open {
                out[i] = (weights[i] * level).ceil() as u64;
            }
            break;
        }
        for i in done {
            out[i] = demands[i];
            remaining -= demands[i] as f64;
        }
        open = rest;
    }
    out
}

#[derive(Default)]
struct LaneState {
    /// Planned fetches by article index; the lowest index, the one nearest
    /// the reader, starts first.
    jobs: BTreeMap<(u8, usize), (MessageId, SizeHint)>,
    /// Open order of this lane's startup set, once it has queued one.
    open_seq: Option<u64>,
    /// Progress of this lane's startup set, for the metrics.
    startup: Arc<StartupTrack>,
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
    /// Ranks this lane's speculation (WI-6419), one per served path that
    /// reads it: a season pack's episodes share volumes. The best wins.
    /// Empty is stream-first off.
    speculation: Vec<(String, Speculation)>,
    /// The lane ranks behind the requested streams now.
    behind: Arc<AtomicBool>,
    /// Bytes this stream has fetched ahead and the reader has not yet taken.
    ready: Arc<AtomicU64>,
    /// The stream's in-flight target from the buffer loop (0 = not seeded).
    ctl: Arc<AtomicU64>,
    /// Articles whose background fetch completed. Only these were fetched, so
    /// only these can be wasted when the volume abandons them (WI-4681).
    landed: Landed,
}

/// The indices of a lane's articles whose background fetch completed.
pub(crate) type Landed = Arc<Mutex<BTreeSet<usize>>>;

/// Lock a landed set; the set is valid after any partial update.
pub(crate) fn lock_landed(landed: &Landed) -> MutexGuard<'_, BTreeSet<usize>> {
    landed
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

/// Counts a lane's startup-set fetches so the open-to-complete time is
/// observed once, when the last one ends after the set is fully queued.
struct StartupTrack {
    opened: Mutex<Option<tokio::time::Instant>>,
    remaining: AtomicUsize,
    sealed: AtomicBool,
    recorded: AtomicBool,
}

impl Default for StartupTrack {
    fn default() -> Self {
        StartupTrack {
            opened: Mutex::new(None),
            remaining: AtomicUsize::new(0),
            sealed: AtomicBool::new(false),
            recorded: AtomicBool::new(false),
        }
    }
}

impl StartupTrack {
    fn maybe_record(&self) {
        if self.sealed.load(Ordering::SeqCst)
            && self.remaining.load(Ordering::SeqCst) == 0
            && !self.recorded.swap(true, Ordering::SeqCst)
            && let Some(at) = *self.opened.lock().unwrap_or_else(|e| e.into_inner())
        {
            nzbvfs_article::telemetry::global().startup_wait(true, at.elapsed());
        }
    }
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

/// Queue class of an open's startup set (WI-4504): urgent, oldest open first.
pub const CLASS_STARTUP: u8 = 0;
/// Queue class of the open burst's tail (a few articles, spared by a seek).
pub const CLASS_BURST: u8 = 1;
/// Queue class of the open burst's head; a seek drops it like any readahead.
pub const CLASS_HEAD: u8 = 2;
/// Queue class of ordinary readahead.
pub const CLASS_STREAM: u8 = 3;

/// Answers, at the time a fetch starts, the class of a file's speculation:
/// [`FetchClass::Readahead`] for a playing or requested stream, a lower class
/// for work behind it.
pub type Speculation = Arc<dyn Fn() -> FetchClass + Send + Sync>;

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
        let (rate, ready, ctl) = {
            let state = lock(&self.state);
            (state.rate.clone(), state.ready.clone(), state.ctl.clone())
        };
        let _ = ready.try_update(Ordering::Relaxed, Ordering::Relaxed, |r| {
            Some(r.saturating_sub(bytes))
        });
        self.pool.adjust(
            rate.load(Ordering::Relaxed),
            ready.load(Ordering::Relaxed),
            &ctl,
        );
    }

    /// Rank this lane's fetches by `speculation` for the reader `key`
    /// (WI-6419), replacing that key's earlier one.
    pub fn set_speculation(&self, key: &str, speculation: Speculation) {
        {
            let mut state = lock(&self.state);
            state.speculation.retain(|(known, _)| known != key);
            state.speculation.push((key.to_string(), speculation));
        }
        rank(&self.state);
    }

    /// The stream's measured read rate, bytes per second: its fair-share weight.
    pub fn set_rate(&self, bytes_per_second: u64) {
        if !self.pool.fair_share {
            return;
        }
        lock(&self.state)
            .rate
            .store(bytes_per_second, Ordering::Relaxed);
    }

    /// This stream's share of the fetch budget in bytes of readahead: the
    /// window it can use without queueing behind its own cap.
    pub fn share_bytes(&self) -> u64 {
        if !self.pool.fair_share {
            return u64::MAX;
        }
        if self.pool.counters.streams.load(Ordering::Relaxed) <= 1 {
            return u64::MAX;
        }
        let ctl = lock(&self.state).ctl.clone();
        self.pool.lane_cap(&ctl) * ARTICLE_ESTIMATE
    }

    /// The indices of this lane's articles whose background fetch completed.
    pub fn landed(&self) -> Landed {
        lock(&self.state).landed.clone()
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

    /// The startup set is fully queued: its completion may now be observed.
    pub fn seal_startup(&self) {
        let track = lock(&self.state).startup.clone();
        track.sealed.store(true, Ordering::SeqCst);
        track.maybe_record();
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
        if class == CLASS_STARTUP {
            if state.jobs.keys().all(|key| key.0 != CLASS_STARTUP) && state.open_seq.is_none() {
                state
                    .startup
                    .opened
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .get_or_insert_with(tokio::time::Instant::now);
            }
            if !state.jobs.contains_key(&(class, index)) {
                state.startup.remaining.fetch_add(1, Ordering::SeqCst);
            }
        }
        if class == CLASS_STARTUP && state.open_seq.is_none() {
            let mut open = self
                .pool
                .startup_open
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            let seq = open.0;
            open.0 += 1;
            open.1.insert(seq);
            state.open_seq = Some(seq);
        }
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
        state.ready.store(0, Ordering::Relaxed);
        let before = state.jobs.len() as u64;
        if all {
            state.jobs.clear();
        } else {
            state.jobs.retain(|key, _| key.0 <= CLASS_BURST);
        }
        self.pool.settle_startup(&mut state);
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
            if !all && class <= CLASS_BURST {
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

fn is_behind(class: Option<FetchClass>) -> bool {
    matches!(class, Some(FetchClass::Intake | FetchClass::Background))
}

/// The lane's speculation class now; also records whether it is behind.
fn rank(state: &Mutex<LaneState>) -> Option<FetchClass> {
    let speculation = lock(state).speculation.clone();
    let class = speculation
        .iter()
        .map(|(_, speculation)| speculation())
        .min_by_key(|class| match class {
            FetchClass::Urgent => 0,
            FetchClass::Readahead => 1,
            FetchClass::Intake => 2,
            FetchClass::Background => 3,
        });
    lock(state)
        .behind
        .store(is_behind(class), Ordering::Relaxed);
    class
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
        let (lane_inflight, lane_ctl) = {
            let state = lock(&state);
            (state.inflight.clone(), state.ctl.clone())
        };
        loop {
            let freed = pool.freed.notified();
            tokio::pin!(freed);
            freed.as_mut().enable();
            rank(&state);
            if lane_inflight.load(Ordering::Relaxed) < pool.lane_cap(&lane_ctl) {
                break;
            }
            // A seek that emptied the lane meanwhile ends the wait.
            if lock(&state).jobs.is_empty() {
                break;
            }
            let _ = tokio::time::timeout(std::time::Duration::from_millis(250), freed).await;
        }
        // WI-4504: a startup job waits for every older open's startup set to
        // be dispatched, so the first stream to open starts first.
        let ranked = rank(&state);
        if is_behind(ranked) {
            // A lane behind the streams neither waits for the start-up queue
            // nor holds a place in it.
            let seq = lock(&state).open_seq.take();
            if let Some(seq) = seq {
                pool.startup_open
                    .lock()
                    .unwrap_or_else(|poisoned| poisoned.into_inner())
                    .1
                    .remove(&seq);
                pool.startup_changed.notify_waiters();
            }
        }
        while !is_behind(ranked) {
            let changed = pool.startup_changed.notified();
            tokio::pin!(changed);
            changed.as_mut().enable();
            let (mine, next) = {
                let state = lock(&state);
                let mine = state
                    .jobs
                    .first_key_value()
                    .filter(|(key, _)| key.0 == CLASS_STARTUP)
                    .and(state.open_seq);
                let next = pool
                    .startup_open
                    .lock()
                    .unwrap_or_else(|poisoned| poisoned.into_inner())
                    .1
                    .first()
                    .copied();
                (mine, next)
            };
            // Other jobs of a lane stand back while any open's startup set is
            // undispatched: later seconds of one stream must not delay the
            // first seconds of another.
            if mine == next && mine.is_some()
                || (mine.is_none() && (next.is_none() || pool.startup_articles == 0))
            {
                break;
            }
            changed.await;
        }
        // Wait for the permit first and take the job after, so a seek that
        // cleared the lane meanwhile spends nothing. The semaphore is never
        // closed; if it were, the lane would simply stop.
        // A lane's rank can change while it waits (a session appears). The
        // wait keeps its place in the queue unless the lane must move to
        // another budget.
        let budget = pool.budget(ranked).clone();
        let acquire = budget.clone().acquire_owned();
        tokio::pin!(acquire);
        let permit = loop {
            tokio::select! {
                permit = &mut acquire => break Some(permit.ok()),
                () = tokio::time::sleep(std::time::Duration::from_millis(250)), if ranked.is_some() => {
                    if !Arc::ptr_eq(pool.budget(rank(&state)), &budget) {
                        break None;
                    }
                }
            }
        };
        let Some(permit) = permit else {
            continue;
        };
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
                .is_none_or(|(key, _)| key.0 <= CLASS_BURST);
            // With stream-first on, the priority wrapper already puts a
            // waiting read ahead of every speculative fetch.
            if burst_next
                || ranked.is_some()
                || pool.readers.waiting.load(Ordering::SeqCst) == 0
                || counters.in_flight.load(Ordering::Relaxed) < READ_PRIORITY_BOUND
            {
                break;
            }
            changed.await;
        }
        let lane = state.clone();
        // Take the job and start its fetch under one lock: a seek that clears
        // the lane either sees this fetch in `running` and aborts it, or runs
        // before the job is taken and the job is never started.
        let mut state = lock(&state);
        let job = match permit {
            Some(permit) => state
                .jobs
                .pop_first()
                .map(|(key, job)| (key.0, key.1, job, permit)),
            None => None,
        };
        let Some((class, index, (id, hint), permit)) = job else {
            let left = state.jobs.len() as u64;
            state.jobs.clear();
            pool.settle_startup(&mut state);
            state.feeding = false;
            state.active.store(false, Ordering::Relaxed);
            counters.queued.fetch_sub(left, Ordering::Relaxed);
            counters.streams.fetch_sub(1, Ordering::Relaxed);
            return;
        };
        pool.settle_startup(&mut state);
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
        let lane = lane.clone();
        let track = (class == CLASS_STARTUP).then(|| state.startup.clone());
        let landed = state.landed.clone();
        let (lane_rate, lane_ready, lane_ctl) =
            (state.rate.clone(), state.ready.clone(), state.ctl.clone());
        let handle = tokio::spawn(async move {
            // The flight lives in the task, so an abort drops it as well as a
            // finished fetch does. The result lands in the cache; a failure is
            // retried, with repair, by the read that needs the article.
            let _flight = flight;
            let started = tokio::time::Instant::now();
            // Nobody waits on this article yet: tell the fetch-priority
            // wrapper (NZBVFS_FETCH_PRIORITY) it is read-ahead. The open-time
            // burst and head are wanted by the reader's next probe: urgent.
            let class = match ranked {
                Some(behind) if is_behind(ranked) => behind,
                _ if class == CLASS_STARTUP
                    || (class <= CLASS_HEAD && timing.startup_articles == 0) =>
                {
                    FetchClass::Urgent
                }
                _ => FetchClass::Readahead,
            };
            let fetch = source.fetch(&id, hint);
            // A ranked read-ahead still queued follows the lane's rank.
            let fetched = if ranked.is_some() && class != FetchClass::Urgent {
                let live = Arc::new(move || rank(&lane).unwrap_or(class));
                nzbvfs_article::priority::with_live_class(live, fetch).await
            } else {
                nzbvfs_article::priority::with_class(class, fetch).await
            };
            if let Ok(decoded) = fetched {
                lock_landed(&landed).insert(index);
                timing.record_latency(started.elapsed());
                let ready = lane_ready.fetch_add(decoded.data.len() as u64, Ordering::Relaxed)
                    + decoded.data.len() as u64;
                timing.adjust(lane_rate.load(Ordering::Relaxed), ready, &lane_ctl);
            }
            if let Some(track) = track {
                track.remaining.fetch_sub(1, Ordering::SeqCst);
                track.maybe_record();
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

    /// WI-6419: with fair share off (the deployed setting), analysed files
    /// behind the streams do not shrink a playing stream's cap.
    #[test]
    fn lanes_behind_do_not_shrink_a_streams_legacy_cap() {
        let pool = PrefetchPool::new(120).with_fair_share(false);
        let film = pool.lane();
        let scans: Vec<Lane> = (0..40).map(|_| pool.lane()).collect();
        for (n, lane) in scans.iter().enumerate() {
            lane.set_speculation(&n.to_string(), Arc::new(|| FetchClass::Background));
            lock(&lane.state).active.store(true, Ordering::Relaxed);
        }
        film.set_speculation("film", Arc::new(|| FetchClass::Readahead));
        lock(&film.state).active.store(true, Ordering::Relaxed);
        pool.set_streams_for_test(41);
        let ctl = lock(&film.state).ctl.clone();
        assert_eq!(pool.lane_cap(&ctl), 120);
    }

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

    /// WI-4497 review: a few fast samples among 1 s fetches do not collapse
    /// the base latency, so demand still ramps above two slots; a genuine
    /// shift to fast fetches is followed once the window turns over.
    #[test]
    fn a_few_fast_samples_do_not_collapse_the_base_latency() {
        let pool = PrefetchPool::new(192);
        let lanes: Vec<_> = (0..4).map(|_| pool.lane()).collect();
        for n in 0..200 {
            let ms = if n % 10 == 3 { 20 } else { 1000 };
            pool.record_latency(Duration::from_millis(ms));
        }
        let base = pool.base_latency_us.load(Ordering::Relaxed);
        assert!(base >= 900_000, "base collapsed to {base} us");
        // With one fast sample in ten the loop still seeds above the floor.
        let ctl = AtomicU64::new(0);
        pool.adjust(1_500_000, 0, &ctl);
        assert!(ctl.load(Ordering::Relaxed) > 2, "seed too low");
        drop(lanes);
        for _ in 0..LATENCY_WINDOW {
            pool.record_latency(Duration::from_millis(50));
        }
        assert!(pool.base_latency_us.load(Ordering::Relaxed) <= 60_000);
    }

    /// `NZBVFS_FAIR_SHARE`: off is the pre-WI-4497 per-stream cap, on is the
    /// fair share; the pool config says which.
    #[test]
    fn fair_share_flag_selects_the_scheduler() {
        let off = PrefetchPool::new(120).with_fair_share(false);
        assert!(!off.fair_share());
        assert!(!PrefetchPool::new(120).without_fair_share().fair_share());
        let on = PrefetchPool::new(120).with_fair_share(true);
        assert!(on.fair_share());
        for (pool, fair) in [(&off, false), (&on, true)] {
            let lanes: Vec<_> = (0..12).map(|_| pool.lane()).collect();
            for l in pool.lanes.lock().unwrap().iter() {
                l.active.upgrade().unwrap().store(true, Ordering::Relaxed);
            }
            // Twelve streams reading (a lane counts once its stream starts).
            pool.counters.streams.store(12, Ordering::Relaxed);
            let ctl = Arc::new(AtomicU64::new(1));
            let cap = pool.lane_cap(&ctl);
            if fair {
                assert!((DEFAULT_MIN_INFLIGHT..=120).contains(&cap), "shared: {cap}");
            } else {
                // 63287433: stream_inflight.min(capacity / streams) = 120 / 12.
                assert_eq!(cap, 10, "legacy cap");
            }
            drop(lanes);
        }
    }

    /// With the flag off, the 12-stream, 120-slot setup schedules exactly as
    /// 63287433 did: cap 10, a 4 MiB burst tail, window safety 3, and no
    /// share clamp or rate weighting. On, the WI-4497 values.
    #[test]
    fn flag_off_matches_the_pre_wi_4497_scheduler_and_on_does_not() {
        let rate = 1_000_000u64;
        for fair in [false, true] {
            let pool = PrefetchPool::new(120)
                .with_fair_share(fair)
                .with_window_floor(0);
            pool.record_latency(Duration::from_secs(1));
            let latency = pool.latency_us.load(Ordering::Relaxed) as u128;
            let lanes: Vec<_> = (0..12).map(|_| pool.lane()).collect();
            for l in pool.lanes.lock().unwrap().iter() {
                l.active.upgrade().unwrap().store(true, Ordering::Relaxed);
            }
            pool.counters.streams.store(12, Ordering::Relaxed);
            let ctl = Arc::new(AtomicU64::new(1));
            let safety = if fair { 2 } else { 3 };
            assert_eq!(
                pool.window_for_rate(rate) as u128,
                (rate as u128 * latency * safety / 1_000_000).min(pool.max_window as u128),
                "window, fair={fair}"
            );
            let want_tail = if fair {
                FAIR_BURST_TAIL
            } else {
                4 * 1024 * 1024
            };
            assert_eq!(pool.burst().1, want_tail, "burst tail, fair={fair}");
            let lane = &lanes[0];
            lane.set_rate(5_000_000);
            if fair {
                assert!(lane.share_bytes() < u64::MAX, "share clamp applies");
                assert_eq!(lock(&lane.state).rate.load(Ordering::Relaxed), 5_000_000);
            } else {
                assert_eq!(pool.lane_cap(&ctl), 10);
                assert_eq!(lane.share_bytes(), u64::MAX, "no share clamp when off");
                assert_eq!(
                    lock(&lane.state).rate.load(Ordering::Relaxed),
                    0,
                    "set_rate is a no-op when off"
                );
            }
            drop(lanes);
        }
        // An explicit tail survives the flag, and the legacy const is 4 MiB.
        assert_eq!(DEFAULT_BURST_TAIL, 4 * 1024 * 1024);
        let pool = PrefetchPool::new(8)
            .with_burst(1, 7 * 1024 * 1024)
            .with_fair_share(false);
        assert_eq!(pool.burst().1, 7 * 1024 * 1024);
    }

    #[test]
    fn the_floor_holds_and_the_buffer_loop_steers() {
        let pool = PrefetchPool::new(16);
        let lanes: Vec<_> = (0..12).map(|_| pool.lane()).collect();
        for l in pool.lanes.lock().unwrap().iter() {
            l.active.upgrade().unwrap().store(true, Ordering::Relaxed);
        }
        let one = Arc::new(AtomicU64::new(1));
        assert!(pool.lane_cap(&one) >= DEFAULT_MIN_INFLIGHT);
        let ctl = AtomicU64::new(6);
        pool.adjust(1_000_000, 0, &ctl);
        assert_eq!(
            ctl.load(Ordering::Relaxed),
            13,
            "below target: refill floor"
        );
        pool.adjust(1_000_000, 0, &ctl);
        assert_eq!(ctl.load(Ordering::Relaxed), 16, "up to the budget");
        pool.adjust(1_000_000, 100_000_000, &ctl);
        assert_eq!(ctl.load(Ordering::Relaxed), 15, "above target lowers");
        let low = AtomicU64::new(DEFAULT_MIN_INFLIGHT);
        pool.adjust(1_000_000, 100_000_000, &low);
        assert_eq!(low.load(Ordering::Relaxed), DEFAULT_MIN_INFLIGHT);
        // The floor while below target refills the buffer in ~one article.
        let pool = PrefetchPool::new(192);
        let ctl = AtomicU64::new(4);
        pool.adjust(3_000_000, 0, &ctl);
        assert!(ctl.load(Ordering::Relaxed) >= 3_000_000 * 10 / ARTICLE_ESTIMATE);
        drop(lanes);
    }

    /// Water-filling: a stream that wants little leaves the rest to the
    /// others, nothing idles, and weights tilt a contended split.
    #[test]
    fn sharing_is_work_conserving_and_weighted() {
        // Two want little, two want everything: the greedy two take the rest.
        let got = weighted_fill(&[4, 4, 100, 100], &[1.0; 4], 40);
        assert_eq!(got, [4, 4, 16, 16]);
        assert_eq!(got.iter().sum::<u64>(), 40);
        // Nobody over-asks: everyone gets exactly what they want.
        assert_eq!(weighted_fill(&[3, 5], &[1.0; 2], 40), [3, 5]);
        // Contended and weighted 2:1.
        assert_eq!(weighted_fill(&[100, 100], &[2.0, 1.0], 30), [20, 10]);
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
