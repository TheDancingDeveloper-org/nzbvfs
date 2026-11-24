//! Viewer-experience metrics for `/metrics` (WI-4514): how long a stream
//! takes to start, how often and how long it stalls while playing, how many
//! streams are open, the intake verdicts and the build identity.
//!
//! The logic is pure: every method takes the instant it happened at, so tests
//! drive a fake clock by adding durations to one `Instant`. Labels stay low
//! cardinality (`kind`, `verdict`, `version`, `sha`); nothing is per file.

use std::fmt::Write as _;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Mutex, OnceLock};
use std::time::{Duration, Instant};

/// Upper bounds, in seconds, of the `nzbvfs_stream_start_seconds` buckets.
pub const START_BUCKETS: [f64; 11] = [0.25, 0.5, 1.0, 2.0, 3.0, 5.0, 8.0, 13.0, 20.0, 30.0, 60.0];

/// A stream has started once this many bytes were served to it.
pub const START_BYTES: u64 = 4 * 1024 * 1024;

/// A read that waits at least this long while the stream is playing is a stall.
pub const STALL_THRESHOLD: Duration = Duration::from_millis(300);

/// Length of one delivery-rate window. A stream needs this much playing
/// history before a slow read can be judged against its own average rate.
pub const RATE_WINDOW: Duration = Duration::from_secs(5);

/// A wait is a stall only if, over the window that ended when the wait began
/// (the wait itself excluded), the stream spent less than this fraction of the
/// time waiting on reads. A reader that reads ahead of real time, such as a
/// Plex scan or transcode, waits on nearly every read by design, so its
/// waiting share is high and its waits are not starvation; a real-time
/// reader that was being served promptly has a low share, so a long wait
/// is a real stall.
pub const STALL_WAIT_FRACTION: f64 = 0.5;

/// A read starting within this distance of the highest offset dispatched, in
/// either direction, still continues the stream: the kernel keeps several
/// readahead reads in flight per handle and completes them out of order.
pub const SEEK_SLACK: u64 = 16 * 1024 * 1024;

/// How a stream's start began.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum StartKind {
    Open,
    Seek,
}

impl StartKind {
    fn index(self) -> usize {
        self as usize
    }

    fn label(self) -> &'static str {
        match self {
            StartKind::Open => "open",
            StartKind::Seek => "seek",
        }
    }
}

/// The intake completeness verdicts, as `nzbvfs_intake_jobs_total` labels.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum IntakeVerdict {
    Complete,
    Degraded,
    Unrecoverable,
    Inconclusive,
}

impl IntakeVerdict {
    const ALL: [IntakeVerdict; 4] = [
        IntakeVerdict::Complete,
        IntakeVerdict::Degraded,
        IntakeVerdict::Unrecoverable,
        IntakeVerdict::Inconclusive,
    ];

    fn index(self) -> usize {
        self as usize
    }

    fn label(self) -> &'static str {
        match self {
            IntakeVerdict::Complete => "complete",
            IntakeVerdict::Degraded => "degraded",
            IntakeVerdict::Unrecoverable => "unrecoverable",
            IntakeVerdict::Inconclusive => "inconclusive",
        }
    }
}

struct Active {
    streams: u64,
    since: Instant,
    /// Stream-seconds accumulated before `since`, in microseconds.
    play_micros: u128,
}

/// The process-wide viewer counters.
pub struct ViewerMetrics {
    start_buckets: [[AtomicU64; START_BUCKETS.len()]; 2],
    start_count: [AtomicU64; 2],
    start_sum_micros: [AtomicU64; 2],
    stalls: AtomicU64,
    stall_micros: AtomicU64,
    /// Waits of at least `STALL_THRESHOLD` that were not counted as stalls
    /// because the stream's delivery rate had not dropped.
    stalls_suppressed: AtomicU64,
    active: Mutex<Active>,
    intake: [AtomicU64; 4],
    /// Bytes returned to FUSE readers: `stream`, then `other`.
    read_bytes: [AtomicU64; 2],
}

static GLOBAL: OnceLock<ViewerMetrics> = OnceLock::new();

/// The process-wide registry.
pub fn global() -> &'static ViewerMetrics {
    GLOBAL.get_or_init(|| ViewerMetrics::new(Instant::now()))
}

/// Prometheus text for the global registry, for a scrape at `Instant::now()`.
pub fn render(version: &str, sha: &str) -> String {
    global().render(Instant::now(), version, sha)
}

fn micros(duration: Duration) -> u64 {
    u64::try_from(duration.as_micros()).unwrap_or(u64::MAX)
}

impl ViewerMetrics {
    /// An empty registry created at `now`.
    pub fn new(now: Instant) -> Self {
        ViewerMetrics {
            start_buckets: std::array::from_fn(|_| std::array::from_fn(|_| AtomicU64::new(0))),
            start_count: std::array::from_fn(|_| AtomicU64::new(0)),
            start_sum_micros: std::array::from_fn(|_| AtomicU64::new(0)),
            stalls: AtomicU64::new(0),
            stall_micros: AtomicU64::new(0),
            stalls_suppressed: AtomicU64::new(0),
            active: Mutex::new(Active {
                streams: 0,
                since: now,
                play_micros: 0,
            }),
            intake: std::array::from_fn(|_| AtomicU64::new(0)),
            read_bytes: std::array::from_fn(|_| AtomicU64::new(0)),
        }
    }

    fn lock_active(&self) -> std::sync::MutexGuard<'_, Active> {
        self.active.lock().unwrap_or_else(|e| e.into_inner())
    }

    fn settle(active: &mut Active, now: Instant) {
        let elapsed = now.saturating_duration_since(active.since);
        active.play_micros += elapsed.as_micros() * u128::from(active.streams);
        if now > active.since {
            active.since = now;
        }
    }

    /// A stream opened at `now`.
    pub fn stream_opened(&self, now: Instant) {
        let mut active = self.lock_active();
        Self::settle(&mut active, now);
        active.streams += 1;
    }

    /// A stream closed at `now`.
    pub fn stream_closed(&self, now: Instant) {
        let mut active = self.lock_active();
        Self::settle(&mut active, now);
        active.streams = active.streams.saturating_sub(1);
    }

    /// Streams open now.
    pub fn streams_active(&self) -> u64 {
        self.lock_active().streams
    }

    /// A stream served its first 4 MiB `elapsed` after its open or seek.
    pub fn stream_started(&self, kind: StartKind, elapsed: Duration) {
        let i = kind.index();
        let seconds = elapsed.as_secs_f64();
        if let Some(bucket) = START_BUCKETS
            .iter()
            .position(|bound| seconds <= *bound)
            .map(|at| &self.start_buckets[i][at])
        {
            bucket.fetch_add(1, Ordering::Relaxed);
        }
        self.start_count[i].fetch_add(1, Ordering::Relaxed);
        self.start_sum_micros[i].fetch_add(micros(elapsed), Ordering::Relaxed);
    }

    /// A playing stream's read waited `elapsed`.
    pub fn stream_stalled(&self, elapsed: Duration) {
        self.stalls.fetch_add(1, Ordering::Relaxed);
        self.stall_micros
            .fetch_add(micros(elapsed), Ordering::Relaxed);
    }

    /// A playing stream's read waited at least the threshold but the stream
    /// was still delivering at its usual rate, so it was not starved.
    pub fn stall_suppressed(&self) {
        self.stalls_suppressed.fetch_add(1, Ordering::Relaxed);
    }

    /// Lifetime waits not counted as stalls.
    pub fn stalls_suppressed_total(&self) -> u64 {
        self.stalls_suppressed.load(Ordering::Relaxed)
    }

    /// `n` bytes went back to a FUSE reader: a playback `stream` or `other`
    /// (import, ffprobe, anything that never reached a playing state).
    pub fn read_bytes(&self, stream: bool, n: u64) {
        self.read_bytes[usize::from(!stream)].fetch_add(n, Ordering::Relaxed);
    }

    /// Lifetime bytes returned to FUSE readers of the given class.
    pub fn read_bytes_total(&self, stream: bool) -> u64 {
        self.read_bytes[usize::from(!stream)].load(Ordering::Relaxed)
    }

    /// An intake completeness check ended with `verdict`.
    pub fn intake_verdict(&self, verdict: IntakeVerdict) {
        self.intake[verdict.index()].fetch_add(1, Ordering::Relaxed);
    }

    /// Lifetime intake checks that ended with `verdict`.
    pub fn intake_count(&self, verdict: IntakeVerdict) -> u64 {
        self.intake[verdict.index()].load(Ordering::Relaxed)
    }

    /// Lifetime stalls and their summed wait.
    pub fn stall_totals(&self) -> (u64, Duration) {
        (
            self.stalls.load(Ordering::Relaxed),
            Duration::from_micros(self.stall_micros.load(Ordering::Relaxed)),
        )
    }

    /// Streams started of `kind`.
    pub fn start_count(&self, kind: StartKind) -> u64 {
        self.start_count[kind.index()].load(Ordering::Relaxed)
    }

    /// Prometheus text, for a scrape at `now`.
    pub fn render(&self, now: Instant, version: &str, sha: &str) -> String {
        let mut out = String::new();
        out.push_str(
            "# HELP nzbvfs_stream_start_seconds Time from a stream's open, or a seek outside its buffer, to the first 4 MiB served.\n\
             # TYPE nzbvfs_stream_start_seconds histogram\n",
        );
        for kind in [StartKind::Open, StartKind::Seek] {
            let i = kind.index();
            let label = kind.label();
            let mut cumulative = 0u64;
            for (bound, bucket) in START_BUCKETS.iter().zip(&self.start_buckets[i]) {
                cumulative += bucket.load(Ordering::Relaxed);
                let _ = writeln!(
                    out,
                    "nzbvfs_stream_start_seconds_bucket{{kind=\"{label}\",le=\"{bound}\"}} {cumulative}"
                );
            }
            let count = self.start_count[i].load(Ordering::Relaxed);
            let _ = write!(
                out,
                "nzbvfs_stream_start_seconds_bucket{{kind=\"{label}\",le=\"+Inf\"}} {count}\n\
                 nzbvfs_stream_start_seconds_sum{{kind=\"{label}\"}} {}\n\
                 nzbvfs_stream_start_seconds_count{{kind=\"{label}\"}} {count}\n",
                self.start_sum_micros[i].load(Ordering::Relaxed) as f64 / 1_000_000.0,
            );
        }
        let (streams, play_micros) = {
            let mut active = self.lock_active();
            Self::settle(&mut active, now);
            (active.streams, active.play_micros)
        };
        let _ = write!(
            out,
            "# HELP nzbvfs_streams_active Streams open now.\n\
             # TYPE nzbvfs_streams_active gauge\n\
             nzbvfs_streams_active {streams}\n\
             # HELP nzbvfs_stream_play_seconds_total Stream-seconds with an open stream, summed over streams.\n\
             # TYPE nzbvfs_stream_play_seconds_total counter\n\
             nzbvfs_stream_play_seconds_total {}\n\
             # HELP nzbvfs_stream_stalls_total Reads of a playing stream that waited at least 0.3 s for data.\n\
             # TYPE nzbvfs_stream_stalls_total counter\n\
             nzbvfs_stream_stalls_total {}\n\
             # HELP nzbvfs_stream_stall_seconds_total Seconds playing streams spent waiting in stalled reads.\n\
             # TYPE nzbvfs_stream_stall_seconds_total counter\n\
             nzbvfs_stream_stall_seconds_total {}\n\
             # HELP nzbvfs_stream_stalls_suppressed_total Waits of at least 0.3 s not counted as stalls because the stream's delivery rate had not dropped below half its average.\n\
             # TYPE nzbvfs_stream_stalls_suppressed_total counter\n\
             nzbvfs_stream_stalls_suppressed_total {}\n\
             # HELP nzbvfs_stream_avg_rate_bytes_per_second Bytes returned to playback streams per stream-second played, over the process lifetime.\n\
             # TYPE nzbvfs_stream_avg_rate_bytes_per_second gauge\n\
             nzbvfs_stream_avg_rate_bytes_per_second {}\n",
            play_micros as f64 / 1_000_000.0,
            self.stalls.load(Ordering::Relaxed),
            self.stall_micros.load(Ordering::Relaxed) as f64 / 1_000_000.0,
            self.stalls_suppressed.load(Ordering::Relaxed),
            if play_micros == 0 {
                0.0
            } else {
                self.read_bytes[0].load(Ordering::Relaxed) as f64 * 1_000_000.0 / play_micros as f64
            },
        );
        let _ = write!(
            out,
            "# HELP nzbvfs_fuse_read_bytes_total Bytes returned to FUSE readers; stream is a tracked playback stream, other is import, probes and anything untracked.\n\
             # TYPE nzbvfs_fuse_read_bytes_total counter\n\
             nzbvfs_fuse_read_bytes_total{{reader=\"stream\"}} {}\n\
             nzbvfs_fuse_read_bytes_total{{reader=\"other\"}} {}\n",
            self.read_bytes[0].load(Ordering::Relaxed),
            self.read_bytes[1].load(Ordering::Relaxed),
        );
        out.push_str(
            "# HELP nzbvfs_intake_jobs_total Intake completeness checks, by verdict.\n\
             # TYPE nzbvfs_intake_jobs_total counter\n",
        );
        for verdict in IntakeVerdict::ALL {
            let _ = writeln!(
                out,
                "nzbvfs_intake_jobs_total{{verdict=\"{}\"}} {}",
                verdict.label(),
                self.intake[verdict.index()].load(Ordering::Relaxed)
            );
        }
        let _ = write!(
            out,
            "# HELP nzbvfs_build_info Build identity; the value is always 1.\n\
             # TYPE nzbvfs_build_info gauge\n\
             nzbvfs_build_info{{version=\"{}\",sha=\"{}\"}} 1\n",
            crate::telemetry::escape_label(version),
            crate::telemetry::escape_label(sha),
        );
        out
    }
}

/// A stream's playing history: when it began and the reads of the last
/// `RATE_WINDOW`, each with how long it waited before being served.
struct Delivery {
    began: Instant,
    recent: std::collections::VecDeque<(Instant, Duration)>,
}

impl Delivery {
    fn new(now: Instant) -> Self {
        Delivery {
            began: now,
            recent: std::collections::VecDeque::new(),
        }
    }

    fn prune(&mut self, now: Instant) {
        while let Some(&(at, _)) = self.recent.front() {
            if now.saturating_duration_since(at) <= RATE_WINDOW {
                break;
            }
            self.recent.pop_front();
        }
    }

    /// Whether a wait that began at `since` and ended at `now` left the stream
    /// starved: it had a full window of history when the wait began, and over
    /// the window that ended when the wait began (the wait excluded) it spent
    /// less than `STALL_WAIT_FRACTION` of the time waiting on reads.
    fn starved(&self, since: Instant, now: Instant) -> bool {
        let since = since.min(now);
        if since.saturating_duration_since(self.began) < RATE_WINDOW {
            // No baseline yet: judge as a plain wait.
            return true;
        }
        // Reads are only pruned by `add`, so the window ending at `since` is
        // still held however long the wait lasted.
        let waited: Duration = self
            .recent
            .iter()
            .filter(|(at, _)| *at <= since && since.saturating_duration_since(*at) < RATE_WINDOW)
            .map(|&(_, w)| w)
            .sum();
        waited.as_secs_f64() < RATE_WINDOW.as_secs_f64() * STALL_WAIT_FRACTION
    }

    fn add(&mut self, now: Instant, waited: Duration) {
        self.prune(now);
        self.recent.push_back((now, waited));
    }
}

enum Phase {
    /// Waiting for the first 4 MiB since `since`.
    Starting {
        kind: StartKind,
        since: Instant,
        served: u64,
    },
    Playing(Delivery),
}

/// One open stream (a FUSE handle): decides what each read means.
pub struct StreamTracker {
    phase: Phase,
    /// The end of the highest read dispatched so far (in flight or done);
    /// `None` before the first read. Only a seek moves it backwards.
    expected: Option<u64>,
    open: bool,
    /// Bytes served while starting: credited to `stream` once the start
    /// completes, to `other` if the stream closes first.
    pending: u64,
    /// Reads dispatched and not yet served or failed.
    in_flight: u64,
    /// While playing with reads in flight: when the stream last made
    /// progress (a read served, or the reads were dispatched to an idle
    /// stream). One stall interval per stream, however many reads share it.
    waiting_since: Option<Instant>,
    /// Bytes served to the client over the stream's life (status API).
    served_total: u64,
}

impl StreamTracker {
    /// A stream opened at `now`; counts it as active.
    pub fn open(metrics: &ViewerMetrics, now: Instant) -> Self {
        metrics.stream_opened(now);
        StreamTracker {
            phase: Phase::Starting {
                kind: StartKind::Open,
                since: now,
                served: 0,
            },
            expected: None,
            open: true,
            pending: 0,
            in_flight: 0,
            waiting_since: None,
            served_total: 0,
        }
    }

    /// A read-only view for the status API.
    pub fn snapshot(&self, now: Instant) -> TrackerView {
        TrackerView {
            starting: matches!(self.phase, Phase::Starting { .. }),
            in_flight: self.in_flight,
            waiting_ms: self
                .waiting_since
                .map(|since| now.saturating_duration_since(since).as_millis() as u64),
            served_total: self.served_total,
        }
    }

    /// A read of `len` bytes at `offset` is dispatched at `now` and will wait
    /// for data. A read beyond the readahead window of the highest offset
    /// dispatched is a seek and restarts the start clock.
    pub fn read_begun(&mut self, offset: u64, len: u64, now: Instant) {
        let end = offset.saturating_add(len);
        if let Some(high) = self.expected {
            let near = offset >= high.saturating_sub(SEEK_SLACK)
                && offset <= high.saturating_add(SEEK_SLACK);
            if near {
                self.expected = Some(high.max(end));
            } else {
                self.expected = Some(end);
                self.phase = Phase::Starting {
                    kind: StartKind::Seek,
                    since: now,
                    served: 0,
                };
                self.pending = 0;
                self.waiting_since = None;
            }
        } else {
            self.expected = Some(end);
        }
        if self.in_flight == 0 && matches!(self.phase, Phase::Playing(_)) {
            self.waiting_since = Some(now);
        }
        self.in_flight += 1;
    }

    /// A dispatched read failed at `now`; it no longer holds the stream waiting.
    pub fn read_failed(&mut self) {
        self.in_flight = self.in_flight.saturating_sub(1);
        if self.in_flight == 0 {
            self.waiting_since = None;
        }
    }

    /// The read of `len` bytes at `offset` finished OK at `now`. A wait while
    /// starting belongs to the start, not a stall; a playing stream that made
    /// no progress for the threshold is one stall, ended by this read, unless
    /// the stream was mostly waiting beforehand (it reads ahead of
    /// real time and waits by design), which counts as suppressed instead.
    pub fn read_served(&mut self, metrics: &ViewerMetrics, len: u64, now: Instant) {
        self.in_flight = self.in_flight.saturating_sub(1);
        self.served_total = self.served_total.saturating_add(len);
        match &mut self.phase {
            Phase::Starting {
                kind,
                since,
                served,
            } => {
                *served = served.saturating_add(len);
                self.pending = self.pending.saturating_add(len);
                if *served >= START_BYTES {
                    metrics.stream_started(*kind, now.saturating_duration_since(*since));
                    metrics.read_bytes(true, std::mem::take(&mut self.pending));
                    self.phase = Phase::Playing(Delivery::new(now));
                    self.waiting_since = (self.in_flight > 0).then_some(now);
                }
            }
            Phase::Playing(delivery) => {
                metrics.read_bytes(true, len);
                let waited = self
                    .waiting_since
                    .map_or(Duration::ZERO, |since| now.saturating_duration_since(since));
                if let Some(since) = self.waiting_since.filter(|_| waited >= STALL_THRESHOLD) {
                    if delivery.starved(since, now) {
                        metrics.stream_stalled(waited);
                    } else {
                        metrics.stall_suppressed();
                    }
                }
                delivery.add(now, waited);
                self.waiting_since = (self.in_flight > 0).then_some(now);
            }
        }
    }

    /// The stream closed at `now`. Idempotent.
    pub fn close(&mut self, metrics: &ViewerMetrics, now: Instant) {
        if self.open {
            self.open = false;
            metrics.read_bytes(false, std::mem::take(&mut self.pending));
            metrics.stream_closed(now);
        }
    }
}

/// What [`StreamTracker::snapshot`] reports.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct TrackerView {
    pub starting: bool,
    pub in_flight: u64,
    /// How long reads have been outstanding without progress.
    pub waiting_ms: Option<u64>,
    pub served_total: u64,
}

/// A waiting stream is reported stalled after this long.
const STALLED_AFTER_MS: u64 = 5_000;

/// Who and what a stream is, fixed at open.
#[derive(Clone, Debug)]
pub struct StreamMeta {
    pub path: String,
    pub title: String,
    pub pid: u32,
    pub uid: u32,
    pub started_at: i64,
}

/// One row of the status API's stream list.
#[derive(Clone, Debug)]
pub struct StreamRow {
    pub id: u64,
    pub meta: StreamMeta,
    pub starting: bool,
    pub in_flight: u64,
    pub stalled: bool,
    pub served_total: u64,
    /// Bytes per second since the previous snapshot of this stream.
    pub speed_bps: u64,
}

struct Entry {
    meta: StreamMeta,
    tracker: std::sync::Weak<Mutex<StreamTracker>>,
    last: Option<(Instant, u64, u64)>,
}

/// The open streams, for the status API. Registered by the filesystem at
/// `open`, removed at `release`; holds only weak references.
#[derive(Default)]
pub struct StreamRegistry {
    next: AtomicU64,
    entries: Mutex<std::collections::BTreeMap<u64, Entry>>,
}

impl StreamRegistry {
    pub fn register(
        &self,
        meta: StreamMeta,
        tracker: &std::sync::Arc<Mutex<StreamTracker>>,
    ) -> u64 {
        let id = self.next.fetch_add(1, Ordering::Relaxed) + 1;
        if let Ok(mut entries) = self.entries.lock() {
            entries.insert(
                id,
                Entry {
                    meta,
                    tracker: std::sync::Arc::downgrade(tracker),
                    last: None,
                },
            );
        }
        id
    }

    pub fn unregister(&self, id: u64) {
        if let Ok(mut entries) = self.entries.lock() {
            entries.remove(&id);
        }
    }

    /// Every live stream, oldest first.
    pub fn snapshot(&self, now: Instant) -> Vec<StreamRow> {
        let Ok(mut entries) = self.entries.lock() else {
            return Vec::new();
        };
        entries.retain(|_, entry| entry.tracker.strong_count() > 0);
        let mut rows = Vec::new();
        for (id, entry) in entries.iter_mut() {
            let Some(tracker) = entry.tracker.upgrade() else {
                continue;
            };
            let view = tracker
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .snapshot(now);
            let speed_bps = match entry.last {
                Some((at, bytes, speed)) => {
                    let dt = now.saturating_duration_since(at);
                    if dt >= Duration::from_secs(1) {
                        let rate = (view.served_total.saturating_sub(bytes) as f64
                            / dt.as_secs_f64()) as u64;
                        entry.last = Some((now, view.served_total, rate));
                        rate
                    } else {
                        speed
                    }
                }
                None => {
                    entry.last = Some((now, view.served_total, 0));
                    0
                }
            };
            rows.push(StreamRow {
                id: *id,
                meta: entry.meta.clone(),
                starting: view.starting,
                in_flight: view.in_flight,
                stalled: view.waiting_ms.is_some_and(|ms| ms >= STALLED_AFTER_MS),
                served_total: view.served_total,
                speed_bps,
            });
        }
        rows
    }
}

static STREAMS: OnceLock<StreamRegistry> = OnceLock::new();

/// The process-wide stream registry.
pub fn streams() -> &'static StreamRegistry {
    STREAMS.get_or_init(StreamRegistry::default)
}

#[cfg(test)]
mod tests {
    use super::*;

    const MIB: u64 = 1024 * 1024;

    #[test]
    fn registry_lists_and_drops_streams() {
        let registry = StreamRegistry::default();
        let metrics = ViewerMetrics::new(Instant::now());
        let tracker =
            std::sync::Arc::new(Mutex::new(StreamTracker::open(&metrics, Instant::now())));
        let meta = StreamMeta {
            path: "/a/b.mkv".into(),
            title: "b".into(),
            pid: 7,
            uid: 1000,
            started_at: 1,
        };
        let id = registry.register(meta, &tracker);
        let rows = registry.snapshot(Instant::now());
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].meta.pid, 7);
        assert!(rows[0].starting && !rows[0].stalled);
        registry.unregister(id);
        assert!(registry.snapshot(Instant::now()).is_empty());
    }

    fn secs(s: f64) -> Duration {
        Duration::from_secs_f64(s)
    }

    fn line<'a>(text: &'a str, prefix: &str) -> &'a str {
        text.lines()
            .find(|l| l.starts_with(prefix))
            .unwrap_or_else(|| panic!("no line starting {prefix:?} in:\n{text}"))
    }

    #[test]
    fn histogram_buckets_are_the_specified_ones() {
        assert_eq!(
            START_BUCKETS,
            [0.25, 0.5, 1.0, 2.0, 3.0, 5.0, 8.0, 13.0, 20.0, 30.0, 60.0]
        );
        let t0 = Instant::now();
        let m = ViewerMetrics::new(t0);
        let text = m.render(t0, "1.0.0", "abc");
        for le in [
            "0.25", "0.5", "1", "2", "3", "5", "8", "13", "20", "30", "60", "+Inf",
        ] {
            for kind in ["open", "seek"] {
                let p =
                    format!("nzbvfs_stream_start_seconds_bucket{{kind=\"{kind}\",le=\"{le}\"}} 0");
                assert!(text.contains(&p), "missing {p}");
            }
        }
        assert!(text.contains("# TYPE nzbvfs_stream_start_seconds histogram"));
    }

    #[test]
    fn start_histogram_is_cumulative_per_kind() {
        let t0 = Instant::now();
        let m = ViewerMetrics::new(t0);
        m.stream_started(StartKind::Open, secs(0.2));
        m.stream_started(StartKind::Open, secs(0.9));
        m.stream_started(StartKind::Open, secs(120.0));
        m.stream_started(StartKind::Seek, secs(4.0));
        let text = m.render(t0, "v", "s");
        let at = |kind: &str, le: &str| {
            line(
                &text,
                &format!("nzbvfs_stream_start_seconds_bucket{{kind=\"{kind}\",le=\"{le}\"}}"),
            )
            .rsplit(' ')
            .next()
            .unwrap()
            .parse::<u64>()
            .unwrap()
        };
        assert_eq!(at("open", "0.25"), 1);
        assert_eq!(at("open", "1"), 2);
        assert_eq!(at("open", "60"), 2);
        assert_eq!(at("open", "+Inf"), 3);
        assert_eq!(at("seek", "3"), 0);
        assert_eq!(at("seek", "5"), 1);
        assert!(text.contains("nzbvfs_stream_start_seconds_count{kind=\"open\"} 3"));
        assert!(text.contains("nzbvfs_stream_start_seconds_sum{kind=\"seek\"} 4"));
    }

    /// Dispatch a read and serve it `wait` later; returns the serve time.
    fn read(
        m: &ViewerMetrics,
        s: &mut StreamTracker,
        off: u64,
        len: u64,
        at: Instant,
        wait: f64,
    ) -> Instant {
        s.read_begun(off, len, at);
        let done = at + secs(wait);
        s.read_served(m, len, done);
        done
    }

    #[test]
    fn open_time_wait_is_a_start_not_a_stall() {
        let t0 = Instant::now();
        let m = ViewerMetrics::new(t0);
        let mut s = StreamTracker::open(&m, t0);
        // The first read waits 7 s for data and delivers 4 MiB.
        read(&m, &mut s, 0, 4 * MIB, t0, 7.0);
        assert_eq!(m.stall_totals().0, 0);
        assert_eq!(m.start_count(StartKind::Open), 1);
        let text = m.render(t0 + secs(7.0), "v", "s");
        assert!(text.contains("nzbvfs_stream_start_seconds_bucket{kind=\"open\",le=\"8\"} 1"));
        assert!(text.contains("nzbvfs_stream_start_seconds_bucket{kind=\"open\",le=\"5\"} 0"));
    }

    #[test]
    fn slow_reads_before_4mib_do_not_stall() {
        let t0 = Instant::now();
        let m = ViewerMetrics::new(t0);
        let mut s = StreamTracker::open(&m, t0);
        let mut now = t0;
        for i in 0..3u64 {
            now = read(&m, &mut s, i * MIB, MIB, now, 1.0);
        }
        assert_eq!(m.stall_totals().0, 0);
        assert_eq!(m.start_count(StartKind::Open), 0);
        read(&m, &mut s, 3 * MIB, MIB, now, 1.0);
        assert_eq!(m.start_count(StartKind::Open), 1);
        assert_eq!(m.stall_totals().0, 0);
    }

    #[test]
    fn playing_read_at_threshold_is_a_stall_below_is_not() {
        let t0 = Instant::now();
        let m = ViewerMetrics::new(t0);
        let mut s = StreamTracker::open(&m, t0);
        read(&m, &mut s, 0, 4 * MIB, t0, 0.1);
        read(&m, &mut s, 4 * MIB, MIB, t0 + secs(1.0), 0.299);
        assert_eq!(m.stall_totals().0, 0);
        read(&m, &mut s, 5 * MIB, MIB, t0 + secs(2.0), 0.3);
        read(&m, &mut s, 6 * MIB, MIB, t0 + secs(3.0), 2.0);
        let (count, total) = m.stall_totals();
        assert_eq!(count, 2);
        assert_eq!(total, secs(2.3));
        let text = m.render(t0 + secs(5.0), "v", "s");
        assert!(text.contains("nzbvfs_stream_stalls_total 2"));
        assert!(text.contains("nzbvfs_stream_stall_seconds_total 2.3"));
    }

    #[test]
    fn shared_wait_across_parallel_reads_is_one_stall() {
        let t0 = Instant::now();
        let m = ViewerMetrics::new(t0);
        let mut s = StreamTracker::open(&m, t0);
        read(&m, &mut s, 0, 4 * MIB, t0, 0.1);
        // Eight 1 MiB readahead reads dispatched together, all served after
        // the same 2 s wait.
        let at = t0 + secs(1.0);
        for i in 0..8u64 {
            s.read_begun(4 * MIB + i * MIB, MIB, at);
        }
        for i in (0..8u64).rev() {
            s.read_served(&m, MIB, at + secs(2.0));
            let _ = i;
        }
        let (count, total) = m.stall_totals();
        assert_eq!(count, 1);
        assert_eq!(total, secs(2.0));
    }

    #[test]
    fn seek_outside_buffer_restarts_as_a_seek_start_without_stall() {
        let t0 = Instant::now();
        let m = ViewerMetrics::new(t0);
        let mut s = StreamTracker::open(&m, t0);
        read(&m, &mut s, 0, 4 * MIB, t0, 0.1);
        // Far jump: the 9 s wait is a seek start, not a stall.
        let at = t0 + secs(10.0);
        read(&m, &mut s, 900 * MIB, 4 * MIB, at, 9.0);
        assert_eq!(m.stall_totals().0, 0);
        assert_eq!(m.start_count(StartKind::Seek), 1);
        let text = m.render(at + secs(9.0), "v", "s");
        assert!(text.contains("nzbvfs_stream_start_seconds_bucket{kind=\"seek\",le=\"13\"} 1"));
        assert!(text.contains("nzbvfs_stream_start_seconds_bucket{kind=\"seek\",le=\"8\"} 0"));
    }

    #[test]
    fn overlapping_readahead_with_out_of_order_completion_is_not_a_seek() {
        let t0 = Instant::now();
        let m = ViewerMetrics::new(t0);
        let mut s = StreamTracker::open(&m, t0);
        read(&m, &mut s, 0, 4 * MIB, t0, 0.1);
        // Sixteen sequential 1 MiB reads in flight at once, none served yet:
        // each starts far past where any finished read ended.
        for i in 0..16u64 {
            s.read_begun(4 * MIB + i * MIB, MIB, t0 + secs(1.0));
        }
        for i in [5u64, 0, 9, 3, 15, 1, 2, 4, 6, 7, 8, 10, 11, 12, 13, 14] {
            let _ = i;
            s.read_served(&m, MIB, t0 + secs(1.05));
        }
        // The next sequential read is still not a seek.
        read(&m, &mut s, 20 * MIB, MIB, t0 + secs(1.1), 0.05);
        assert_eq!(m.start_count(StartKind::Seek), 0);
        assert_eq!(m.stall_totals().0, 0);
    }

    #[test]
    fn real_seek_beyond_the_window_is_still_detected() {
        let t0 = Instant::now();
        let m = ViewerMetrics::new(t0);
        let mut s = StreamTracker::open(&m, t0);
        read(&m, &mut s, 0, 4 * MIB, t0, 0.1);
        for i in 0..4u64 {
            s.read_begun(4 * MIB + i * MIB, MIB, t0 + secs(1.0));
        }
        // A jump well past the in-flight window, then one backwards.
        let at = t0 + secs(2.0);
        read(
            &m,
            &mut s,
            4 * MIB + SEEK_SLACK + 64 * MIB,
            4 * MIB,
            at,
            1.0,
        );
        assert_eq!(m.start_count(StartKind::Seek), 1);
        read(&m, &mut s, 0, 4 * MIB, at + secs(2.0), 1.0);
        assert_eq!(m.start_count(StartKind::Seek), 2);
    }

    #[test]
    fn nearby_overlapping_read_is_not_a_seek() {
        let t0 = Instant::now();
        let m = ViewerMetrics::new(t0);
        let mut s = StreamTracker::open(&m, t0);
        read(&m, &mut s, 0, 4 * MIB, t0, 0.1);
        read(&m, &mut s, 4 * MIB - 512 * 1024, MIB, t0 + secs(1.0), 0.5);
        assert_eq!(m.start_count(StartKind::Seek), 0);
        assert_eq!(m.stall_totals().0, 1);
    }

    #[test]
    fn active_gauge_and_play_seconds_follow_open_streams() {
        let t0 = Instant::now();
        let m = ViewerMetrics::new(t0);
        let mut a = StreamTracker::open(&m, t0);
        let mut b = StreamTracker::open(&m, t0 + secs(10.0));
        assert_eq!(m.streams_active(), 2);
        a.close(&m, t0 + secs(20.0));
        a.close(&m, t0 + secs(25.0)); // idempotent
        assert_eq!(m.streams_active(), 1);
        // a: 20 s, b: 10 s until the close at 20 s, then 5 s more by 25 s.
        let text = m.render(t0 + secs(25.0), "v", "s");
        assert!(text.contains("nzbvfs_streams_active 1"));
        assert!(text.contains("nzbvfs_stream_play_seconds_total 35"));
        b.close(&m, t0 + secs(30.0));
        let text = m.render(t0 + secs(100.0), "v", "s");
        assert!(text.contains("nzbvfs_streams_active 0"));
        assert!(text.contains("nzbvfs_stream_play_seconds_total 40"));
    }

    #[test]
    fn intake_verdicts_and_build_info_are_exposed() {
        let t0 = Instant::now();
        let m = ViewerMetrics::new(t0);
        m.intake_verdict(IntakeVerdict::Complete);
        m.intake_verdict(IntakeVerdict::Complete);
        m.intake_verdict(IntakeVerdict::Degraded);
        m.intake_verdict(IntakeVerdict::Unrecoverable);
        let text = m.render(t0, "1.2.3", "deadbeef");
        assert!(text.contains("nzbvfs_intake_jobs_total{verdict=\"complete\"} 2"));
        assert!(text.contains("nzbvfs_intake_jobs_total{verdict=\"degraded\"} 1"));
        assert!(text.contains("nzbvfs_intake_jobs_total{verdict=\"unrecoverable\"} 1"));
        assert!(text.contains("nzbvfs_intake_jobs_total{verdict=\"inconclusive\"} 0"));
        assert!(text.contains("# TYPE nzbvfs_intake_jobs_total counter"));
        assert!(text.contains("nzbvfs_build_info{version=\"1.2.3\",sha=\"deadbeef\"} 1"));
        assert!(text.contains("# TYPE nzbvfs_build_info gauge"));
    }

    #[test]
    fn read_bytes_split_stream_from_other_and_are_exposed() {
        let t0 = Instant::now();
        let m = ViewerMetrics::new(t0);
        // A probe reads 1 MiB and closes before the start completes: other.
        let mut probe = StreamTracker::open(&m, t0);
        probe.read_begun(0, MIB, t0);
        probe.read_served(&m, MIB, t0);
        assert_eq!(m.read_bytes_total(true), 0);
        probe.close(&m, t0);
        assert_eq!(m.read_bytes_total(false), MIB);
        // A playback stream: the 4 MiB that start it, then 2 MiB more.
        let mut s = StreamTracker::open(&m, t0);
        s.read_begun(0, 2 * MIB, t0);
        s.read_served(&m, 2 * MIB, t0);
        assert_eq!(m.read_bytes_total(true), 0);
        s.read_begun(2 * MIB, 2 * MIB, t0);
        s.read_served(&m, 2 * MIB, t0);
        s.read_begun(4 * MIB, 2 * MIB, t0);
        s.read_served(&m, 2 * MIB, t0);
        s.close(&m, t0);
        assert_eq!(m.read_bytes_total(true), 6 * MIB);
        assert_eq!(m.read_bytes_total(false), MIB);
        let text = m.render(t0, "v", "s");
        assert!(text.contains("# TYPE nzbvfs_fuse_read_bytes_total counter"));
        assert!(text.contains(&format!(
            "nzbvfs_fuse_read_bytes_total{{reader=\"stream\"}} {}",
            6 * MIB
        )));
        assert!(text.contains(&format!(
            "nzbvfs_fuse_read_bytes_total{{reader=\"other\"}} {MIB}"
        )));
    }

    /// Start a stream at `t0` that has begun playing; returns the next time.
    fn playing(m: &ViewerMetrics, s: &mut StreamTracker, t0: Instant) -> Instant {
        read(m, s, 0, 4 * MIB, t0, 0.0)
    }

    #[test]
    fn fast_reader_that_waits_on_each_read_is_not_stalling() {
        let t0 = Instant::now();
        let m = ViewerMetrics::new(t0);
        let mut s = StreamTracker::open(&m, t0);
        let mut now = playing(&m, &mut s, t0);
        // 4 MiB reads, each waiting 0.5 s: ~8 MiB/s, far above any real-time
        // bitrate, with a wait on every read. The first RATE_WINDOW has no
        // baseline yet, so run past it before judging.
        let mut off = 4 * MIB;
        while now.duration_since(t0) < RATE_WINDOW + secs(1.0) {
            now = read(&m, &mut s, off, 4 * MIB, now, 0.5);
            off += 4 * MIB;
        }
        let warmup = m.stall_totals().0;
        let suppressed = m.stalls_suppressed_total();
        for _ in 0..60 {
            now = read(&m, &mut s, off, 4 * MIB, now, 0.5);
            off += 4 * MIB;
        }
        assert_eq!(m.stall_totals().0, warmup);
        assert_eq!(m.stalls_suppressed_total() - suppressed, 60);
    }

    #[test]
    fn real_time_reader_that_starves_is_stalling() {
        let t0 = Instant::now();
        let m = ViewerMetrics::new(t0);
        let mut s = StreamTracker::open(&m, t0);
        let mut now = playing(&m, &mut s, t0);
        // 20 s of real-time delivery: 1 MiB read after each 1 s, no waits.
        let mut off = 4 * MIB;
        for _ in 0..20 {
            now += secs(1.0);
            now = read(&m, &mut s, off, MIB, now, 0.0);
            off += MIB;
        }
        assert_eq!(m.stall_totals().0, 0);
        // Then the provider starves it for 4 s.
        read(&m, &mut s, off, MIB, now, 4.0);
        let (count, total) = m.stall_totals();
        assert_eq!(count, 1);
        assert_eq!(total, secs(4.0));
        assert_eq!(m.stalls_suppressed_total(), 0);
    }

    #[test]
    fn real_time_reader_waiting_one_or_two_seconds_stalls_once() {
        for wait in [1.0, 2.0] {
            let t0 = Instant::now();
            let m = ViewerMetrics::new(t0);
            let mut s = StreamTracker::open(&m, t0);
            let mut now = playing(&m, &mut s, t0);
            let mut off = 4 * MIB;
            for _ in 0..20 {
                now += secs(1.0);
                now = read(&m, &mut s, off, MIB, now, 0.0);
                off += MIB;
            }
            read(&m, &mut s, off, MIB, now, wait);
            let (count, total) = m.stall_totals();
            assert_eq!(count, 1, "wait {wait}");
            assert_eq!(total, secs(wait));
            assert_eq!(m.stalls_suppressed_total(), 0);
        }
    }

    #[test]
    fn avg_rate_is_exported() {
        let t0 = Instant::now();
        let m = ViewerMetrics::new(t0);
        let mut s = StreamTracker::open(&m, t0);
        playing(&m, &mut s, t0);
        let text = m.render(t0 + secs(2.0), "v", "s");
        // 4 MiB over 2 stream-seconds.
        assert!(text.contains(&format!(
            "nzbvfs_stream_avg_rate_bytes_per_second {}",
            2 * MIB
        )));
        assert!(text.contains("nzbvfs_stream_stalls_suppressed_total 0"));
    }

    #[test]
    fn every_metric_has_help_and_type() {
        let t0 = Instant::now();
        let m = ViewerMetrics::new(t0);
        let text = m.render(t0, "v", "s");
        for (name, kind) in [
            ("nzbvfs_stream_start_seconds", "histogram"),
            ("nzbvfs_stream_stall_seconds_total", "counter"),
            ("nzbvfs_stream_stalls_total", "counter"),
            ("nzbvfs_stream_play_seconds_total", "counter"),
            ("nzbvfs_stream_stalls_suppressed_total", "counter"),
            ("nzbvfs_stream_avg_rate_bytes_per_second", "gauge"),
            ("nzbvfs_streams_active", "gauge"),
            ("nzbvfs_intake_jobs_total", "counter"),
            ("nzbvfs_fuse_read_bytes_total", "counter"),
            ("nzbvfs_build_info", "gauge"),
        ] {
            assert!(text.contains(&format!("# HELP {name} ")), "{name} help");
            assert!(
                text.contains(&format!("# TYPE {name} {kind}")),
                "{name} type"
            );
        }
    }
}
