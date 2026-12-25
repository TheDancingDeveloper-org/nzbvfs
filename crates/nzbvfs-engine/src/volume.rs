//! One posted volume, read by absolute byte offset.
//!
//! The volume knows its NZB segments in order but, deliberately, not every
//! article's yEnc extents: fetching all of them at open would download the
//! release. It probes the first and last article (which validate the volume's
//! begin and end), estimates the article covering a requested offset from the
//! NZB's encoded sizes, fetches it, and keeps the learned span. Sequential
//! reads and seeks inside a volume converge in a fetch or two.

use std::collections::BTreeMap;
use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex, OnceLock};

use nzbvfs_article::telemetry::Phase;

use crate::error::{OpenError, ReadError, invalid};
use crate::layout::{SegmentRef, VolumeLayout};
use crate::memory;
use crate::prefetch::{Landed, Lane, PrefetchPool, WasteCause, lock_landed};
use crate::recovery::{RepairFailure, RepairSession};
use crate::source::{ByteSource, Decoded, MessageId, SizeHint};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Span {
    pub begin: u64,
    pub end: u64,
}

impl Span {
    fn len(self) -> u64 {
        self.end.saturating_sub(self.begin)
    }
}

struct State {
    length: u64,
    spans: BTreeMap<usize, Span>,
    ratio: Option<f64>,
    /// The length was inferred from neighbouring volumes, not read from the
    /// last article's extent; the first read checks it.
    inferred: bool,
}

/// The window a fresh, or freshly seeked, reader prefetches.
pub const PREFETCH_MIN_BYTES: u64 = 4 * 1024 * 1024;
/// The window sequential reads grow to.
pub const PREFETCH_MAX_BYTES: u64 = crate::prefetch::DEFAULT_MAX_WINDOW;
/// Started indices remembered per volume before the set is reset.
const PREFETCH_TRACKED: usize = 4096;
/// Read runs tracked per volume: concurrent readers of one member (two
/// players, a scanner and a player) each keep their own run.
const PREFETCH_RUNS: usize = 4;
/// How far behind a run's furthest read a read may land and still belong to
/// the run. FUSE reads are served concurrently, so one stream's in-flight
/// readahead requests reach the engine in any order (WI-4442).
const PREFETCH_BEHIND_BYTES: u64 = PREFETCH_MAX_BYTES;

/// One reader's sequential run through a volume.
#[derive(Clone, Copy, Debug)]
struct Run {
    /// Where the run began; nothing before it belongs to the run.
    start: u64,
    /// The furthest read end seen in the run.
    expected: u64,
    window: u64,
    /// When the run was last read, in `Prefetch::tick` units.
    used: u64,
    /// Bytes the reader has consumed in the run; the window grows with them.
    consumed: u64,
    /// Start of the current rate sample, and the bytes consumed at its start.
    mark_at: tokio::time::Instant,
    mark_consumed: u64,
    /// When the run's data began to flow and the bytes consumed by then, for
    /// its average rate (the fair-share weight); set by its first growth, so
    /// the first article's round trip is not counted against the stream.
    flowing: Option<(tokio::time::Instant, u64)>,
    /// Smoothed recent read rate of the run, bytes per second.
    rate: u64,
}

/// A run that has consumed this much is clearly sequential, and gets the
/// rate-sized window (WI-4490).
const SEQUENTIAL_BYTES: u64 = 1024 * 1024;

impl Run {
    /// A read at `offset` continues this run: it lands between the run's
    /// start (at most `PREFETCH_BEHIND_BYTES` behind its furthest read) and
    /// the end of its readahead window. Only a read outside that is a seek.
    fn covers(&self, offset: u64) -> bool {
        let low = self
            .start
            .max(self.expected.saturating_sub(PREFETCH_BEHIND_BYTES));
        let high = self.expected.saturating_add(self.window);
        low <= offset && offset <= high
    }
}

/// The articles one read's readahead covers, from `plan_readahead`.
struct Readahead {
    first: usize,
    last: usize,
    /// The read began a new run. Its article is fetched before the window,
    /// so the window does not compete with the read for connections.
    seek: bool,
    /// Head and tail article ranges of the open-time burst, if this read is
    /// the volume's first.
    burst: Option<[(usize, usize); 3]>,
}

/// Readahead for one volume (#32). Articles are fetched one at a time by the
/// read path; this starts the ones a read covers, and a window past it,
/// concurrently in the background. The source is single-flight, so the read
/// that follows joins a fetch already in flight instead of repeating it.
struct Prefetch {
    /// This stream's queue in the engine-wide budget, which permits are
    /// shared out of round-robin between streams (WI-4442).
    lane: Lane,
    /// Live runs, at most `PREFETCH_RUNS`; the least recently read is
    /// replaced first.
    runs: Vec<Run>,
    tick: u64,
    /// Article indices already started in the current runs.
    started: HashSet<usize>,
    /// Queued or started articles no reader has read yet: each is either
    /// counted useful when read or wasted when the run is abandoned.
    pending: HashMap<usize, u64>,
    /// The articles of `pending` whose background fetch has completed. Only
    /// these were fetched, so only these can be wasted: a planned fetch that
    /// was dropped before it started cost nothing (WI-4681).
    landed: Landed,
    /// The members of `pending` queued as open burst, to count apart.
    burst_pending: HashSet<usize>,
    /// The open-time burst has been queued for this volume.
    burst_done: bool,
    /// The window ceiling, in bytes.
    max_window: u64,
    /// The pool, for the read-priority gate.
    read_pool: Option<PrefetchPool>,
}

impl Prefetch {
    /// Drop the queue and forget every run: the readers have gone.
    fn stop(&mut self) {
        self.lane.clear_all();
        self.runs.clear();
        self.started.clear();
        self.burst_done = false;
        self.abandon_pending(WasteCause::Close);
    }

    /// Articles prefetched and never read, when their run is abandoned.
    fn abandon_pending(&mut self, cause: WasteCause) {
        let landed = std::mem::take(&mut *lock_landed(&self.landed));
        let burst = std::mem::take(&mut self.burst_pending);
        let (mut wasted, mut burst_bytes, mut other_bytes) = (0u64, 0u64, 0u64);
        for (index, bytes) in self.pending.drain() {
            // Never fetched: it was dropped from the queue before it started.
            if !landed.contains(&index) {
                continue;
            }
            wasted += 1;
            if burst.contains(&index) {
                burst_bytes += bytes;
            } else {
                other_bytes += bytes;
            }
        }
        if wasted > 0 {
            nzbvfs_article::telemetry::global().prefetch_wasted(wasted);
            if let Some(pool) = &self.read_pool {
                pool.record_wasted_bytes(WasteCause::Burst, burst_bytes);
                pool.record_wasted_bytes(cause, other_bytes);
            }
        }
    }
}

impl Drop for Prefetch {
    fn drop(&mut self) {
        self.abandon_pending(WasteCause::Close);
    }
}

/// The window after `consumed` bytes of a run: the minimum plus the bytes
/// the reader has actually taken, up to `max`.
fn window_for(consumed: u64, max: u64) -> u64 {
    PREFETCH_MIN_BYTES.saturating_add(consumed).min(max)
}

impl<S: ByteSource> Drop for Volume<S> {
    fn drop(&mut self) {
        memory::HOT.forget(self.id);
        memory::VOLUMES.fetch_sub(1, std::sync::atomic::Ordering::Relaxed);
    }
}

pub(crate) struct Volume<S: ByteSource> {
    pub name: String,
    pub segments: Vec<SegmentRef>,
    source: Arc<S>,
    total_encoded: u64,
    state: Mutex<State>,
    repair: OnceLock<Arc<RepairSession<S>>>,
    /// Articles this volume repaired itself. The durable cache is the sink in
    /// production, but a read of the volume that follows a repair must not
    /// repair the same article again when no cache is configured.
    repaired: Arc<Mutex<HashMap<usize, Decoded>>>,
    prefetch: OnceLock<Mutex<Prefetch>>,
    /// Names this volume's articles in the process-wide hot store.
    id: u64,
    /// Articles fetched by `locate` (steps), for tests and diagnosis.
    locate_steps: std::sync::atomic::AtomicU64,
}

impl<S: ByteSource> Volume<S> {
    pub fn new(name: String, segments: Vec<SegmentRef>, source: Arc<S>) -> Result<Self, OpenError> {
        if segments.is_empty() {
            return Err(invalid(format!("volume {name:?} has no segments")));
        }
        let total_encoded = segments.iter().fold(0u64, |total, segment| {
            total.saturating_add(segment.encoded_bytes)
        });
        Ok(Volume {
            name,
            segments,
            source,
            total_encoded,
            state: Mutex::new(State {
                length: 0,
                spans: BTreeMap::new(),
                ratio: None,
                inferred: false,
            }),
            repair: OnceLock::new(),
            repaired: Arc::new(Mutex::new(HashMap::new())),
            prefetch: OnceLock::new(),
            id: {
                static NEXT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
                memory::VOLUMES.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
            },
            locate_steps: std::sync::atomic::AtomicU64::new(0),
        })
    }

    /// Attach the release's repair session. Called once, after the layout and
    /// the parity set are both known; a volume with no session behaves exactly
    /// as it did before repair existed.
    /// The release's repair session, once attached.
    pub(crate) fn repair_session(&self) -> Option<Arc<RepairSession<S>>> {
        self.repair.get().cloned()
    }

    pub fn attach_repair(&self, session: Arc<RepairSession<S>>) {
        let _ = self.repair.set(session);
    }

    /// Turn on background readahead from the shared `pool`. Only worth it
    /// when the source keeps what it fetches (the segment cache); without one
    /// the prefetched bytes would be discarded.
    pub fn attach_prefetch(&self, pool: &PrefetchPool) {
        let lane = pool.lane();
        let landed = lane.landed();
        let _ = self.prefetch.set(Mutex::new(Prefetch {
            lane,
            runs: Vec::new(),
            tick: 0,
            started: HashSet::new(),
            pending: HashMap::new(),
            landed,
            burst_pending: HashSet::new(),
            burst_done: false,
            max_window: pool.max_window(),
            read_pool: Some(pool.clone()),
        }));
    }

    /// Drop this volume's queued readahead and its runs, when no open handle
    /// reads it any more, and the decoded articles it kept hot. The volume
    /// stays usable; the next read starts a new run.
    pub fn stop_prefetch(&self) {
        memory::HOT.forget(self.id);
        if let Some(prefetch) = self.prefetch.get()
            && let Ok(mut prefetch) = prefetch.lock()
        {
            prefetch.stop();
        }
    }

    /// Rank this volume's speculative fetches (WI-6419).
    pub fn set_speculation(&self, key: &str, speculation: crate::prefetch::Speculation) {
        if let Some(prefetch) = self.prefetch.get()
            && let Ok(prefetch) = prefetch.lock()
        {
            prefetch.lane.set_speculation(key, speculation);
        }
    }

    /// Plan the background fetches for `[offset, end)` and the readahead
    /// window past it. Never waits.
    ///
    /// A read inside a live run continues it, in whatever order concurrent
    /// reads arrive; one that advances the run grows its window. A read
    /// outside every run starts a new one: a seek, or another reader. That
    /// drops what the lane still holds and aborts what it has running; the
    /// runs that remain re-plan their windows on their next read. The plan
    /// is queued by [`Self::queue_readahead`], at once for a continuing read
    /// and after the read's own article for a seek (WI-4457).
    fn plan_readahead(&self, offset: u64, end: u64) -> Option<Readahead> {
        let prefetch = self.prefetch.get()?;
        let Ok(mut guard) = prefetch.lock() else {
            return None;
        };
        let prefetch = &mut *guard;
        prefetch.tick += 1;
        let tick = prefetch.tick;
        let max_window = prefetch.max_window;
        let first_run = prefetch.runs.is_empty() && !prefetch.burst_done;
        let (plan_end, seek) = match prefetch.runs.iter_mut().find(|run| run.covers(offset)) {
            Some(run) => {
                if end > run.expected {
                    // Grow with the bytes taken, not with the reads made.
                    run.consumed = run.consumed.saturating_add(end - run.expected);
                    prefetch.lane.delivered(end - run.expected);
                    if run.consumed >= SEQUENTIAL_BYTES {
                        crate::audit::STREAM_ACTIVITY.touch(crate::audit::now_millis());
                    }
                    run.window = match &prefetch.read_pool {
                        Some(pool) if run.consumed >= SEQUENTIAL_BYTES => {
                            let secs = run.mark_at.elapsed().as_secs_f64();
                            if secs >= 0.5 {
                                let sample =
                                    ((run.consumed - run.mark_consumed) as f64 / secs) as u64;
                                run.rate = if run.rate == 0 {
                                    sample
                                } else {
                                    (run.rate + sample) / 2
                                };
                                run.mark_at = tokio::time::Instant::now();
                                run.mark_consumed = run.consumed;
                            }
                            // Never shrink a window already granted.
                            pool.window_for_rate(run.rate)
                                .max(window_for(run.consumed, max_window))
                                .max(run.window.min(pool.window_floor()))
                        }
                        _ => window_for(run.consumed, max_window),
                    };
                    run.expected = end;
                    // Weight by the run's average rate, not the smoothed
                    // sample: cached reads arrive in bursts, and a burst
                    // would claim slots the stream does not keep busy.
                    let (since, base) = *run
                        .flowing
                        .get_or_insert((tokio::time::Instant::now(), run.consumed));
                    let secs = since.elapsed().as_secs_f64();
                    if run.consumed - base >= SEQUENTIAL_BYTES && secs >= 1.0 {
                        prefetch
                            .lane
                            .set_rate(((run.consumed - base) as f64 / secs) as u64);
                    }
                    // Readahead beyond the stream's share of the fetch budget
                    // would only queue behind its own cap, then be wasted when
                    // the stream ends (WI-4497).
                    run.window = run
                        .window
                        .min(prefetch.lane.share_bytes().max(PREFETCH_MIN_BYTES))
                        .min(max_window);
                }
                run.used = tick;
                (run.expected.saturating_add(run.window), false)
            }
            None => {
                // A seek. Abort what the old position still has running, so
                // the read at this one is not queued behind it.
                prefetch.started.clear();
                prefetch.lane.clear();
                prefetch.abandon_pending(WasteCause::Seek);
                if prefetch.runs.len() >= PREFETCH_RUNS
                    && let Some(oldest) = prefetch
                        .runs
                        .iter()
                        .enumerate()
                        .min_by_key(|(_, run)| run.used)
                        .map(|(at, _)| at)
                {
                    prefetch.runs.swap_remove(oldest);
                }
                prefetch.runs.push(Run {
                    start: offset,
                    expected: end,
                    window: PREFETCH_MIN_BYTES.min(max_window),
                    used: tick,
                    consumed: 0,
                    mark_at: tokio::time::Instant::now(),
                    mark_consumed: 0,
                    flowing: None,
                    rate: 0,
                });
                (end.saturating_add(PREFETCH_MIN_BYTES.min(max_window)), true)
            }
        };
        let length = self.length().unwrap_or(0);
        // The volume's first read also bursts its head and tail, in parallel
        // and ahead of any window: players probe both ends at open.
        let burst = match (first_run, &prefetch.read_pool) {
            (true, Some(pool)) => {
                prefetch.burst_done = true;
                let (head, tail) = pool.burst();
                let at_read = pool.burst_at_read();
                // WI-4503: follow the first read; the tail stays small.
                let tail = if at_read {
                    tail.min(crate::prefetch::FAIR_BURST_TAIL)
                } else {
                    tail
                };
                let head_from = if at_read { offset.min(length) } else { 0 };
                let last_seg = self.segments.len().saturating_sub(1);
                let head_range = (head > 0 && length > 0 && head_from < length)
                    .then(|| {
                        let first = self.index_for(head_from).ok()?;
                        let last = self
                            .index_for((head_from.saturating_add(head)).min(length) - 1)
                            .ok()?;
                        Some((first, (last + 1).min(last_seg)))
                    })
                    .flatten();
                let tail_range = (tail > 0 && length > 0)
                    .then(|| self.index_for(length.saturating_sub(tail)).ok())
                    .flatten()
                    .map(|first| (first, last_seg));
                // WI-4504: only the read's article and the next K are urgent.
                let startup = pool.startup_articles();
                let (startup_range, head_range) = match head_range {
                    Some((first, last)) if at_read && startup > 0 => (
                        Some((first, (first + startup).min(last))),
                        ((first + startup + 1) <= last).then_some((first + startup + 1, last)),
                    ),
                    other => (None, other),
                };
                match (head_range, tail_range, startup_range) {
                    (None, None, None) => None,
                    (h, t, st) => Some([
                        h.unwrap_or((1, 0)),
                        t.unwrap_or((1, 0)),
                        st.unwrap_or((1, 0)),
                    ]),
                }
            }
            _ => None,
        };
        let last_byte = plan_end.min(length).saturating_sub(1);
        let (Ok(first), Ok(last)) = (self.index_for(offset), self.index_for(last_byte)) else {
            return None;
        };
        // The read's own article is fetched by the read; an estimate can land
        // one article short at the far end, so widen by one there only.
        let last = (last + 1).min(self.segments.len().saturating_sub(1));
        Some(Readahead {
            first,
            last,
            seek,
            burst,
        })
    }

    /// Queue the planned articles this volume has not started yet.
    fn queue_readahead(&self, plan: Readahead) {
        let Some(prefetch) = self.prefetch.get() else {
            return;
        };
        let Ok(mut prefetch) = prefetch.lock() else {
            return;
        };
        let Ok(handle) = tokio::runtime::Handle::try_current() else {
            return;
        };
        nzbvfs_article::telemetry::global().readahead_plan();
        // The burst first, at top priority: tail then head, so the cues or
        // moov are in flight with the head rather than behind it.
        if let Some(ranges) = plan.burst {
            for (class, (first, last)) in [
                (crate::prefetch::CLASS_STARTUP, ranges[2]),
                (crate::prefetch::CLASS_BURST, ranges[1]),
                (crate::prefetch::CLASS_HEAD, ranges[0]),
            ] {
                for index in first..=last {
                    if !prefetch.started.insert(index) {
                        continue;
                    }
                    let Some(segment) = self.segments.get(index) else {
                        continue;
                    };
                    let Ok(id) = MessageId::parse(&segment.message_id) else {
                        continue;
                    };
                    let hint = SizeHint::encoded(segment.encoded_bytes);
                    prefetch.pending.insert(index, segment.encoded_bytes);
                    lock_landed(&prefetch.landed).remove(&index);
                    prefetch.burst_pending.insert(index);
                    prefetch
                        .lane
                        .push_class(class, index, (id, hint), &self.source, &handle);
                }
            }
            prefetch.lane.seal_startup();
        }
        for index in plan.first..=plan.last {
            if !prefetch.started.insert(index) {
                continue;
            }
            let Some(segment) = self.segments.get(index) else {
                continue;
            };
            let Ok(id) = MessageId::parse(&segment.message_id) else {
                continue;
            };
            let hint = SizeHint::encoded(segment.encoded_bytes);
            prefetch.pending.insert(index, segment.encoded_bytes);
            lock_landed(&prefetch.landed).remove(&index);
            prefetch.lane.push(index, (id, hint), &self.source, &handle);
        }
        // A long sequential run must not grow the set without bound; losing
        // it only means a later read may start an already-cached fetch.
        if prefetch.started.len() > PREFETCH_TRACKED {
            prefetch.started.clear();
        }
    }

    /// The article covering `offset`: a learned span if one covers it, else
    /// the estimate.
    fn index_for(&self, offset: u64) -> Result<usize, ReadError> {
        let known = {
            let state = self.lock_state()?;
            state
                .spans
                .iter()
                .find(|(_, span)| span.begin <= offset && offset < span.end)
                .map(|(index, _)| *index)
        };
        match known {
            Some(index) => Ok(index),
            None => self.estimate_index(offset),
        }
    }

    pub fn from_layout(layout: &VolumeLayout, source: Arc<S>) -> Result<Self, OpenError> {
        let volume = Self::new(layout.name.clone(), layout.segments.clone(), source)?;
        volume
            .set_length(layout.length)
            .map_err(|error| invalid(error.to_string()))?;
        Ok(volume)
    }

    pub fn set_length(&self, length: u64) -> Result<(), ReadError> {
        let mut state = self.lock_state()?;
        if state.length != 0 && state.length != length {
            return Err(ReadError::InvalidLayout {
                detail: format!(
                    "volume {:?} length was {} and cannot become {length}",
                    self.name, state.length
                ),
            });
        }
        state.length = length;
        Ok(())
    }

    /// Set a length that was inferred rather than read. The first read of the
    /// volume verifies it against the last article's own extent.
    pub fn set_inferred_length(&self, length: u64) -> Result<(), ReadError> {
        self.set_length(length)?;
        self.lock_state()?.inferred = true;
        Ok(())
    }

    /// Check an inferred length against the last article's extent, once.
    async fn verify_inferred(&self) -> Result<(), ReadError> {
        let (length, inferred) = {
            let state = self.lock_state()?;
            (state.length, state.inferred)
        };
        if !inferred {
            return Ok(());
        }
        let last_index = self.segments.len().saturating_sub(1);
        let (span, _) = self.fetch_with_repair(last_index).await?;
        if span.end != length {
            return Err(ReadError::InvalidLayout {
                detail: format!(
                    "volume {:?} inferred length {length} disagrees with its yEnc extents ({})",
                    self.name, span.end
                ),
            });
        }
        self.lock_state()?.inferred = false;
        Ok(())
    }

    pub fn length(&self) -> Result<u64, ReadError> {
        Ok(self.lock_state()?.length)
    }

    pub fn layout(&self) -> Result<VolumeLayout, ReadError> {
        Ok(VolumeLayout {
            name: self.name.clone(),
            length: self.lock_state()?.length,
            segments: self.segments.clone(),
        })
    }

    fn lock_state(&self) -> Result<std::sync::MutexGuard<'_, State>, ReadError> {
        self.state.lock().map_err(|_| ReadError::InvalidLayout {
            detail: format!("volume {:?} state is poisoned", self.name),
        })
    }

    /// Fetch the first and last article. The first must start at byte 0 and
    /// the last defines the volume's length; both come from `=ypart`, never
    /// from a `=ybegin size` that can be random.
    pub async fn init(&self) -> Result<(Span, Span), OpenError> {
        let first_index = 0usize;
        let last_index = self.segments.len().saturating_sub(1);
        let (first, _) = self.fetch_index(first_index).await?;
        let (last, _) = self.fetch_index(last_index).await?;
        if first.begin != 0 {
            return Err(invalid(format!(
                "volume {:?} first article begins at {} rather than 0",
                self.name, first.begin
            )));
        }
        if last.end == 0 || last.end < first.end {
            return Err(invalid(format!(
                "volume {:?} last article ends at {} before the first ends at {}",
                self.name, last.end, first.end
            )));
        }
        {
            let mut state = self.lock_state()?;
            state.length = last.end;
        }
        Ok((first, last))
    }

    /// Read `buf.len()` bytes at `offset`. Every byte comes from an article's
    /// authoritative `=ypart` extent.
    pub async fn read_at(&self, offset: u64, buf: &mut [u8]) -> Result<(), ReadError> {
        self.read_span(offset, buf, false).await
    }

    /// [`Self::read_at`] for the pre-warm (WI-4491), when `warm` is set. A
    /// warm read plans no readahead and no open burst, takes no read
    /// priority from the lane and records nothing in the prefetch runs, so
    /// the warm-up cannot reset a run a stream is reading.
    pub(crate) async fn read_span(
        &self,
        mut offset: u64,
        buf: &mut [u8],
        warm: bool,
    ) -> Result<(), ReadError> {
        if buf.is_empty() {
            return Ok(());
        }
        self.verify_inferred().await?;
        let length = self.length()?;
        let end = offset
            .checked_add(buf.len() as u64)
            .filter(|end| *end <= length)
            .ok_or(ReadError::OutOfRange {
                offset,
                len: buf.len() as u64,
                size: length,
            })?;
        // A continuing read queues its readahead now. A seek queues it once
        // its own article is in hand: the window must not take connections
        // from the article the reader is waiting for.
        let opened = tokio::time::Instant::now();
        let plan = if warm {
            None
        } else {
            self.plan_readahead(offset, end)
        };
        let first_read = plan.as_ref().is_some_and(|plan| plan.burst.is_some());
        // The open burst starts at once, beside the read's own article.
        let plan = plan.map(|mut plan| {
            if let Some(burst) = plan.burst.take() {
                self.queue_readahead(Readahead {
                    first: 1,
                    last: 0,
                    seek: false,
                    burst: Some(burst),
                });
            }
            plan
        });
        let mut deferred = match plan {
            Some(plan) if plan.seek => Some(plan),
            Some(plan) => {
                self.queue_readahead(plan);
                None
            }
            None => None,
        };
        let mut filled = 0usize;
        while offset < end {
            let located = tokio::time::Instant::now();
            let (index, span, decoded) = self.locate(offset, warm).await?;
            nzbvfs_article::telemetry::global().phase(Phase::Locate, located.elapsed());
            nzbvfs_article::telemetry::global().read_wait(located.elapsed());
            if let Some(plan) = deferred.take() {
                self.queue_readahead(plan);
            }
            if !warm {
                self.note_read(index);
            }
            let from = offset.max(span.begin);
            let to = end.min(span.end);
            if to <= from {
                return Err(ReadError::InvalidLayout {
                    detail: format!(
                        "volume {:?} article {index} extent {}..{} does not cover offset {offset}",
                        self.name, span.begin, span.end
                    ),
                });
            }
            let from_in_article =
                usize::try_from(from - span.begin).map_err(|_| ReadError::InvalidLayout {
                    detail: "article offset does not fit usize".into(),
                })?;
            let count = usize::try_from(to - from).map_err(|_| ReadError::InvalidLayout {
                detail: "read length does not fit usize".into(),
            })?;
            let article_end =
                from_in_article
                    .checked_add(count)
                    .ok_or_else(|| ReadError::InvalidLayout {
                        detail: "article span overflows".into(),
                    })?;
            let bytes = decoded
                .data
                .get(from_in_article..article_end)
                .ok_or_else(|| ReadError::InvalidLayout {
                    detail: format!(
                        "article {index} of volume {:?} is shorter than its extent",
                        self.name
                    ),
                })?;
            let room_end = filled
                .checked_add(count)
                .ok_or_else(|| ReadError::InvalidLayout {
                    detail: "read buffer overflows".into(),
                })?;
            let room = buf
                .get_mut(filled..room_end)
                .ok_or_else(|| ReadError::InvalidLayout {
                    detail: "read buffer is too short".into(),
                })?;
            room.copy_from_slice(bytes);
            filled = room_end;
            offset = to;
        }
        if first_read
            && let Some(prefetch) = self.prefetch.get()
            && let Ok(prefetch) = prefetch.lock()
            && let Some(pool) = &prefetch.read_pool
        {
            pool.record_ttfb(opened.elapsed());
            if pool.startup_articles() > 0 {
                nzbvfs_article::telemetry::global().startup_wait(false, opened.elapsed());
            }
        }
        Ok(())
    }

    /// A prefix of the volume, up to `max` bytes. Used for the archive headers.
    pub async fn prefix(&self, max: usize) -> Result<Vec<u8>, OpenError> {
        let length = self.length().map_err(OpenError::from)?;
        let want = u64::try_from(max).unwrap_or(u64::MAX).min(length);
        let want = usize::try_from(want).map_err(|_| OpenError::InvalidLayout {
            detail: "prefix does not fit usize".into(),
        })?;
        let mut out = vec![0u8; want];
        self.read_at(0, &mut out).await.map_err(OpenError::from)?;
        Ok(out)
    }

    async fn fetch_index(&self, index: usize) -> Result<(Span, Decoded), OpenError> {
        let segment = self
            .segments
            .get(index)
            .ok_or_else(|| OpenError::InvalidLayout {
                detail: format!("volume {:?} has no segment {index}", self.name),
            })?;
        let id = MessageId::parse(&segment.message_id).map_err(|error| OpenError::Nzb {
            detail: format!("stored message-id {:?}: {error}", segment.message_id),
        })?;
        let decoded = self
            .source
            .fetch(&id, SizeHint::encoded(segment.encoded_bytes))
            .await?;
        if decoded.end <= decoded.begin {
            return Err(invalid(format!(
                "volume {:?} article {index} has extent {}..{}",
                self.name, decoded.begin, decoded.end
            )));
        }
        if decoded.data.len() as u64 != decoded.end.saturating_sub(decoded.begin) {
            return Err(invalid(format!(
                "volume {:?} article {index} carries {} bytes for extent {}..{}",
                self.name,
                decoded.data.len(),
                decoded.begin,
                decoded.end
            )));
        }
        let span = Span {
            begin: decoded.begin,
            end: decoded.end,
        };
        {
            let mut state = self.lock_state().map_err(OpenError::from)?;
            state.spans.insert(index, span);
            let known_len: u64 = state.spans.values().map(|span| span.len()).sum();
            let known_encoded: u64 = state
                .spans
                .keys()
                .filter_map(|index| self.segments.get(*index))
                .fold(0u64, |total, segment| {
                    total.saturating_add(segment.encoded_bytes)
                });
            if known_encoded > 0 && known_len > 0 {
                state.ratio = Some(known_len as f64 / known_encoded as f64);
            }
        }
        Ok((span, decoded))
    }

    /// Fetch one article, repairing it when it is missing or corrupt and the
    /// release has a PAR2 set with parity to spend.
    ///
    /// The repair runs as its own task and the read waits at most
    /// `session.deadline()`. A timed-out repair keeps running and writes
    /// through the sink, so the retry finds the article in the cache.
    async fn fetch_with_repair(&self, index: usize) -> Result<(Span, Decoded), ReadError> {
        // A repair already running for this title (started by another read)
        // is waited for, within the read deadline, then the read is retried
        // from the repaired map or cache instead of failing with EIO.
        // One deadline bounds the whole call, repair waits included.
        let start = tokio::time::Instant::now();
        loop {
            let budget = match self.repair.get() {
                Some(session) => session.deadline().saturating_sub(start.elapsed()),
                None => std::time::Duration::MAX,
            };
            match self.fetch_with_repair_once(index, budget).await {
                Err(ReadError::RepairPending { id }) => {
                    let Some(session) = self.repair.get().cloned() else {
                        return Err(ReadError::RepairPending { id });
                    };
                    let remaining = session.deadline().saturating_sub(start.elapsed());
                    if remaining.is_zero()
                        || tokio::time::timeout(remaining, session.wait_idle())
                            .await
                            .is_err()
                    {
                        return Err(ReadError::RepairPending { id });
                    }
                }
                other => return other,
            }
        }
    }

    async fn fetch_with_repair_once(
        &self,
        index: usize,
        budget: std::time::Duration,
    ) -> Result<(Span, Decoded), ReadError> {
        if let Some(decoded) = self
            .repaired
            .lock()
            .map_err(|_| ReadError::InvalidLayout {
                detail: format!("volume {:?} repaired map is poisoned", self.name),
            })?
            .get(&index)
            .cloned()
        {
            return Ok((
                Span {
                    begin: decoded.begin,
                    end: decoded.end,
                },
                decoded,
            ));
        }
        let error = match self.fetch_index(index).await {
            Ok(article) => return Ok(article),
            Err(OpenError::Article(
                error @ (crate::source::ArticleError::Missing { .. }
                | crate::source::ArticleError::Corrupt { .. }),
            )) => error,
            Err(other) => return Err(other.into()),
        };
        let Some(session) = self.repair.get().cloned() else {
            return Err(ReadError::Article(error));
        };
        let id = self
            .segments
            .get(index)
            .map(|segment| segment.message_id.clone())
            .unwrap_or_default();
        let name = self.name.clone();
        let cause = error.to_string();
        let deadline = budget;
        let counters = session.counters().clone();
        let repaired = self.repaired.clone();
        let mut task = tokio::spawn(async move {
            let outcome = session.repair(name, index, cause).await;
            if let (Ok(outcome), Ok(mut map)) = (&outcome, repaired.lock()) {
                map.insert(index, outcome.decoded.clone());
            }
            outcome
        });
        match tokio::time::timeout(deadline, &mut task).await {
            Ok(Ok(Ok(outcome))) => Ok((
                Span {
                    begin: outcome.decoded.begin,
                    end: outcome.decoded.end,
                },
                outcome.decoded,
            )),
            Ok(Ok(Err(RepairFailure::Busy))) => Err(ReadError::RepairPending { id }),
            Ok(Ok(Err(failure))) => Err(failure.into()),
            Ok(Err(join)) => Err(ReadError::Repair {
                detail: format!("repair task failed: {join}"),
            }),
            Err(_) => {
                counters.deadline_exceeded();
                Err(ReadError::RepairPending { id })
            }
        }
    }

    /// Find the article covering `offset`, learning spans until it does.
    ///
    /// The NZB's encoded sizes only estimate which article holds a byte. When
    /// the estimate is off, neighbouring articles are ordered by extent, so
    /// stepping one index toward the offset converges without re-guessing the
    /// same article forever (the failure mode at an article boundary).
    async fn locate(&self, offset: u64, warm: bool) -> Result<(usize, Span, Decoded), ReadError> {
        if let Some(hit) = self.hot_article(offset) {
            return Ok(hit);
        }
        let known = {
            let state = self.lock_state()?;
            state
                .spans
                .iter()
                .find(|(_, span)| span.begin <= offset && offset < span.end)
                .map(|(index, _)| *index)
        };
        let mut index = known.unwrap_or(self.estimate_index(offset)?);
        let mut last_error = None;
        for _ in 0..self.segments.len().saturating_add(2) {
            nzbvfs_article::telemetry::global().locate_fetch();
            self.locate_steps
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            // An article no prefetch has started is fetched by this read
            // alone: it goes ahead of new prefetches until it arrives.
            let _priority = if warm {
                None
            } else {
                self.read_priority(index)
            };
            let (span, decoded) = self.fetch_with_repair(index).await?;
            if span.begin <= offset && offset < span.end {
                self.remember_hot(index, span, &decoded);
                return Ok((index, span, decoded));
            }
            last_error = Some(format!(
                "article {index} spans {}..{} and does not cover {offset}",
                span.begin, span.end
            ));
            let next = if span.end <= offset {
                index.checked_add(1)
            } else {
                index.checked_sub(1)
            };
            let Some(next) = next.filter(|next| *next < self.segments.len()) else {
                break;
            };
            index = next;
        }
        Err(ReadError::InvalidLayout {
            detail: last_error.unwrap_or_else(|| format!("could not locate offset {offset}")),
        })
    }

    fn hot_article(&self, offset: u64) -> Option<(usize, Span, Decoded)> {
        memory::HOT.get(self.id, offset)
    }

    fn remember_hot(&self, index: usize, span: Span, decoded: &Decoded) {
        memory::HOT.put(self.id, index, span, decoded.clone());
    }

    /// A reader took article `index`: a prefetched one was useful.
    fn note_read(&self, index: usize) {
        if let Some(prefetch) = self.prefetch.get()
            && let Ok(mut prefetch) = prefetch.lock()
            && prefetch.pending.remove(&index).is_some()
        {
            prefetch.burst_pending.remove(&index);
            lock_landed(&prefetch.landed).remove(&index);
            nzbvfs_article::telemetry::global().prefetch_useful();
        }
    }

    /// The read-priority guard, when the read's article is one no prefetch
    /// has started.
    fn read_priority(&self, index: usize) -> Option<crate::prefetch::ReadWait> {
        let prefetch = self.prefetch.get()?.lock().ok()?;
        if prefetch.started.contains(&index) {
            return None;
        }
        prefetch.read_pool.as_ref().map(PrefetchPool::read_wait)
    }

    /// Estimate the article covering `offset`, interpolating from the
    /// nearest article whose extent is known. Between two known spans the
    /// bytes-per-encoded-byte of the gap itself is used, so an estimate is
    /// exact for the article right after a known one (a sequential read) and
    /// close for a seek between known spans; the volume-wide ratio is only
    /// the fallback when nothing is known.
    fn estimate_index(&self, offset: u64) -> Result<usize, ReadError> {
        if self.segments.is_empty() {
            return Err(ReadError::InvalidLayout {
                detail: format!("volume {:?} has no segments", self.name),
            });
        }
        let state = self.lock_state()?;
        let global = state
            .ratio
            .unwrap_or_else(|| {
                if self.total_encoded > 0 && state.length > 0 {
                    state.length as f64 / self.total_encoded as f64
                } else {
                    1.0
                }
            })
            .max(f64::MIN_POSITIVE);
        let encoded = |index: usize| {
            self.segments
                .get(index)
                .map_or(1, |segment| segment.encoded_bytes.max(1)) as f64
        };
        // Nearest known span at or before the offset, and the nearest after.
        let mut below: Option<(usize, Span)> = None;
        let mut above: Option<(usize, Span)> = None;
        for (index, span) in &state.spans {
            if span.begin <= offset {
                if below.is_none_or(|(_, b)| span.begin >= b.begin) {
                    below = Some((*index, *span));
                }
            } else if above.is_none_or(|(_, a)| span.begin < a.begin) {
                above = Some((*index, *span));
            }
        }
        let last = self.segments.len() - 1;
        let anchored = match (below, above) {
            (Some((lo_index, lo)), above) => {
                // Local ratio across the gap to the next known span.
                let ratio = above
                    .and_then(|(hi_index, hi)| {
                        let encoded_gap: f64 = (lo_index + 1..hi_index).map(encoded).sum();
                        let bytes_gap = hi.begin.saturating_sub(lo.end) as f64;
                        (encoded_gap > 0.0 && bytes_gap > 0.0).then(|| bytes_gap / encoded_gap)
                    })
                    .unwrap_or(global)
                    .max(f64::MIN_POSITIVE);
                let want = offset.saturating_sub(lo.end) as f64;
                let mut acc = 0f64;
                let mut index = lo_index + 1;
                while index < last {
                    acc += encoded(index) * ratio;
                    if acc > want {
                        break;
                    }
                    index += 1;
                }
                let ceiling = above.map_or(last, |(hi_index, _)| hi_index.saturating_sub(1));
                Some(index.min(ceiling.max(lo_index)).min(last))
            }
            (None, Some((hi_index, hi))) => {
                // Walk back from the next known span.
                let want = hi.begin.saturating_sub(offset) as f64;
                let mut acc = 0f64;
                let mut index = hi_index;
                while index > 0 {
                    index -= 1;
                    acc += encoded(index) * global;
                    if acc >= want {
                        break;
                    }
                }
                Some(index)
            }
            (None, None) => None,
        };
        if let Some(index) = anchored {
            return Ok(index);
        }
        let target = (offset as f64 / global) as u64;
        let mut seen = 0u64;
        for (index, segment) in self.segments.iter().enumerate() {
            seen = seen.saturating_add(segment.encoded_bytes.max(1));
            if seen > target {
                return Ok(index);
            }
        }
        Ok(self.segments.len() - 1)
    }
}

#[cfg(test)]
mod prefetch_tests {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Duration;

    use bytes::Bytes;

    use super::*;
    use crate::source::{ArticleError, ArticleSource};
    use nzbvfs_article::Presence;
    use tokio::time::Instant;
    const TTFB_COUNT: usize = crate::prefetch::TTFB_BUCKETS_S.len();

    const ARTICLE: u64 = 64 * 1024;
    const ARTICLES: usize = 20;

    /// Article `n` covers `[n*ARTICLE, (n+1)*ARTICLE)`. Each fetch takes a
    /// while, so concurrent fetches overlap and can be counted.
    #[derive(Default)]
    struct SlowSource {
        calls: AtomicUsize,
        /// Fetches that ran to completion: an aborted one never counts.
        completed: AtomicUsize,
        in_flight: AtomicUsize,
        peak: AtomicUsize,
        /// Message-ids in the order their fetches started.
        log: Mutex<Vec<String>>,
    }

    impl ArticleSource for SlowSource {
        async fn fetch(&self, id: &MessageId, _hint: SizeHint) -> Result<Decoded, ArticleError> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            self.log.lock().unwrap().push(id.as_str().to_string());
            let now = self.in_flight.fetch_add(1, Ordering::SeqCst) + 1;
            self.peak.fetch_max(now, Ordering::SeqCst);
            tokio::time::sleep(Duration::from_millis(30)).await;
            self.in_flight.fetch_sub(1, Ordering::SeqCst);
            self.completed.fetch_add(1, Ordering::SeqCst);
            let n: u64 = id
                .as_str()
                .trim_start_matches(|c: char| !c.is_ascii_digit())
                .split('@')
                .next()
                .unwrap()
                .parse()
                .unwrap();
            Ok(Decoded {
                begin: n * ARTICLE,
                end: (n + 1) * ARTICLE,
                data: Bytes::from(vec![n as u8; ARTICLE as usize]),
                crc_ok: Some(true),
                meta: Default::default(),
            })
        }

        async fn exists(&self, _id: &MessageId) -> Presence {
            Presence::Present
        }
    }

    fn volume(source: Arc<SlowSource>) -> Volume<SlowSource> {
        named_volume(source, 'a')
    }

    /// A volume whose message-ids start with `tag`, so a shared source's log
    /// says which volume each fetch served.
    fn named_volume(source: Arc<SlowSource>, tag: char) -> Volume<SlowSource> {
        sized_volume(source, tag, ARTICLES)
    }

    /// A volume of `articles` articles, tagged like [`named_volume`].
    fn sized_volume<S: ArticleSource + 'static>(
        source: Arc<S>,
        tag: char,
        articles: usize,
    ) -> Volume<S> {
        let segments = (0..articles)
            .map(|n| SegmentRef {
                message_id: format!("<{tag}{n}@prefetch.test>"),
                number: n as u32 + 1,
                encoded_bytes: ARTICLE,
            })
            .collect();
        let volume = Volume::new("v".into(), segments, source).unwrap();
        volume.set_length(articles as u64 * ARTICLE).unwrap();
        volume
    }

    async fn settle(source: &SlowSource, calls: usize) {
        for _ in 0..200 {
            if source.calls.load(Ordering::SeqCst) >= calls
                && source.in_flight.load(Ordering::SeqCst) == 0
            {
                return;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    }

    /// Wait until the pool has nothing queued or running, and return its
    /// final view.
    async fn idle(pool: &PrefetchPool) -> crate::prefetch::PrefetchStats {
        for _ in 0..400 {
            let stats = pool.stats();
            if stats.queued == 0 && stats.in_flight == 0 && stats.streams == 0 {
                return stats;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        pool.stats()
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn without_prefetch_a_read_fetches_only_its_article() {
        let source = Arc::new(SlowSource::default());
        let volume = volume(source.clone());
        let mut buf = [0u8; 16];
        volume.read_at(0, &mut buf).await.unwrap();
        settle(&source, 1).await;
        assert_eq!(source.calls.load(Ordering::SeqCst), 1);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_read_starts_the_window_concurrently_and_within_the_bound() {
        let source = Arc::new(SlowSource::default());
        let volume = volume(source.clone());
        volume.attach_prefetch(&PrefetchPool::new(4));
        let mut buf = [0u8; 16];
        volume.read_at(0, &mut buf).await.unwrap();
        assert_eq!(buf, [0u8; 16]);
        // The 4 MiB window covers all 20 articles of 64 KiB.
        settle(&source, ARTICLES).await;
        assert!(
            source.calls.load(Ordering::SeqCst) >= ARTICLES,
            "every article in the window was fetched: {}",
            source.calls.load(Ordering::SeqCst)
        );
        let peak = source.peak.load(Ordering::SeqCst);
        // Four prefetch permits plus the read's own fetch.
        assert!((2..=5).contains(&peak), "peak in flight = {peak}");
    }

    /// #42/WI-4442: eight streams share a budget of four. Stream `a` queues
    /// its whole window first and the others read a moment later. Every
    /// stream must make progress: none may wait for `a`'s window to drain.
    /// Under the old single FIFO, the next fetches all went to `a`.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn eight_streams_share_the_prefetch_budget_round_robin() {
        let source = Arc::new(SlowSource::default());
        let pool = PrefetchPool::new(4);
        let tags = ['a', 'b', 'c', 'd', 'e', 'f', 'g', 'h'];
        let volumes: Vec<_> = tags
            .iter()
            .map(|tag| {
                let volume = named_volume(source.clone(), *tag);
                volume.attach_prefetch(&pool);
                volume
            })
            .collect();
        let mut buf = [0u8; 16];
        for volume in &volumes {
            volume.read_at(0, &mut buf).await.unwrap();
        }
        let mark = source.log.lock().unwrap().len();
        let stats = pool.stats();
        assert_eq!(stats.streams, tags.len() as u64, "{stats:?}");
        settle(&source, tags.len() * ARTICLES).await;
        let log = source.log.lock().unwrap().clone();
        // The fetches started after every stream had read, in start order.
        let next: Vec<&String> = log.iter().skip(mark).take(2 * tags.len()).collect();
        eprintln!("prefetch order after all reads: {next:?}");
        for tag in tags {
            let share = next
                .iter()
                .filter(|id| id.starts_with(&format!("<{tag}")))
                .count();
            assert!(
                share >= 1,
                "stream {tag} got none of the next {} prefetch fetches: {next:?}",
                next.len()
            );
        }
        let idle = idle(&pool).await;
        assert_eq!(
            (idle.queued, idle.in_flight, idle.streams),
            (0, 0, 0),
            "{idle:?}"
        );
    }

    /// Fairness costs a lone stream nothing: it still fills the budget.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_lone_stream_uses_the_whole_budget() {
        let source = Arc::new(SlowSource::default());
        let volume = volume(source.clone());
        volume.attach_prefetch(&PrefetchPool::new(4));
        let mut buf = [0u8; 16];
        volume.read_at(0, &mut buf).await.unwrap();
        settle(&source, ARTICLES).await;
        let peak = source.peak.load(Ordering::SeqCst);
        assert!(peak >= 4, "peak in flight = {peak}");
    }

    /// How long a stale article holds its connection in [`Stalling`].
    const STALE_HOLD: Duration = Duration::from_secs(3);

    /// A source with two connections, as a provider pool has. Articles
    /// `1..100` are stale: they hold a connection for [`STALE_HOLD`] before
    /// they answer. The rest answer at once.
    struct Stalling {
        connections: tokio::sync::Semaphore,
    }

    impl ArticleSource for Stalling {
        async fn fetch(&self, id: &MessageId, _hint: SizeHint) -> Result<Decoded, ArticleError> {
            let n: u64 = id
                .as_str()
                .trim_start_matches(|c: char| !c.is_ascii_digit())
                .split('@')
                .next()
                .unwrap()
                .parse()
                .unwrap();
            let _connection = self.connections.acquire().await.unwrap();
            if (1..100).contains(&n) {
                tokio::time::sleep(STALE_HOLD).await;
            }
            Ok(Decoded {
                begin: n * ARTICLE,
                end: (n + 1) * ARTICLE,
                data: Bytes::from(vec![n as u8; ARTICLE as usize]),
                crc_ok: Some(true),
                meta: Default::default(),
            })
        }

        async fn exists(&self, _id: &MessageId) -> Presence {
            Presence::Present
        }
    }

    /// WI-4457: after a seek, the read at the new position must not queue
    /// behind the old position's readahead. Here the window of article 0
    /// holds both connections for three seconds each. The seek to article
    /// 150 aborts that window and reads at once; before this, it waited in
    /// the connection queue behind every stale fetch.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_seek_aborts_the_stale_window_and_reads_at_once() {
        let segments = (0..ARTICLES * 10)
            .map(|n| SegmentRef {
                message_id: format!("<a{n}@prefetch.test>"),
                number: n as u32 + 1,
                encoded_bytes: ARTICLE,
            })
            .collect();
        let source = Arc::new(Stalling {
            connections: tokio::sync::Semaphore::new(2),
        });
        let volume = Volume::new("v".into(), segments, source).unwrap();
        volume.set_length(ARTICLES as u64 * 10 * ARTICLE).unwrap();
        let pool = PrefetchPool::new(4).with_burst(0, 0);
        volume.attach_prefetch(&pool);

        let mut buf = [0u8; 16];
        volume.read_at(0, &mut buf).await.unwrap();
        // Let the window's first fetches take the connections.
        tokio::time::sleep(Duration::from_millis(100)).await;

        let mut target = [0u8; 16];
        let seek = volume.read_at(150 * ARTICLE, &mut target);
        tokio::time::timeout(Duration::from_secs(1), seek)
            .await
            .expect("the seek read waited behind the stale readahead")
            .unwrap();
        assert_eq!(target[0], 150);
        let stats = pool.stats();
        assert!(
            stats.cancelled > 0,
            "stale fetches were not aborted: {stats:?}"
        );
        let stats = idle(&pool).await;
        assert_eq!(
            (stats.queued, stats.in_flight, stats.streams),
            (0, 0, 0),
            "{stats:?}"
        );
    }

    fn runs(volume: &Volume<SlowSource>) -> Vec<Run> {
        volume.prefetch.get().unwrap().lock().unwrap().runs.clone()
    }

    /// WI-4442 review: with FUSE reads served concurrently, one stream's
    /// in-flight readahead requests reach the engine out of order. They
    /// continue the stream's run: the window keeps growing and nothing
    /// queued is dropped. Exact-offset matching took each one for a seek.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn out_of_order_reads_continue_the_run() {
        let source = Arc::new(SlowSource::default());
        let volume = sized_volume(source, 'a', 200);
        let pool = PrefetchPool::new(2);
        volume.attach_prefetch(&pool);
        let at = |n: u64| n * ARTICLE;
        let mut buf = [0u8; 16];
        volume.read_at(at(0), &mut buf).await.unwrap();
        // Three reads in flight at once, plus two that arrive reversed.
        let (mut x, mut y, mut z) = ([0u8; 16], [0u8; 16], [0u8; 16]);
        let (rx, ry, rz) = tokio::join!(
            volume.read_at(at(3), &mut x),
            volume.read_at(at(1), &mut y),
            volume.read_at(at(2), &mut z),
        );
        rx.unwrap();
        ry.unwrap();
        rz.unwrap();
        assert_eq!((x[0], y[0], z[0]), (3, 1, 2));
        volume.read_at(at(5), &mut buf).await.unwrap();
        volume.read_at(at(4), &mut buf).await.unwrap();

        let stats = pool.stats();
        assert_eq!(stats.dropped, 0, "nothing queued was dropped: {stats:?}");
        let runs = runs(&volume);
        assert_eq!(runs.len(), 1, "one run: {runs:?}");
        assert!(
            runs[0].window > PREFETCH_MIN_BYTES,
            "the window grew: {runs:?}"
        );
    }

    /// Two readers of one member each keep their own run, so they do not
    /// reset each other's window or drop each other's queue on every read.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn two_readers_of_one_volume_keep_their_own_runs() {
        let source = Arc::new(SlowSource::default());
        let volume = sized_volume(source, 'a', 200);
        let pool = PrefetchPool::new(2);
        volume.attach_prefetch(&pool);
        let mut buf = [0u8; 16];
        // Reader `b` is far outside reader `a`'s window (150 articles of
        // 64 KiB is past 4 MiB); its first read is a new run.
        volume.read_at(0, &mut buf).await.unwrap();
        volume.read_at(150 * ARTICLE, &mut buf).await.unwrap();
        let after_join = pool.stats().dropped;
        for n in 1..6u64 {
            volume.read_at(n * ARTICLE, &mut buf).await.unwrap();
            assert_eq!(buf[0], n as u8);
            volume.read_at((150 + n) * ARTICLE, &mut buf).await.unwrap();
            assert_eq!(buf[0], (150 + n) as u8);
        }
        let stats = pool.stats();
        assert_eq!(
            stats.dropped, after_join,
            "alternating readers dropped nothing more: {stats:?}"
        );
        let runs = runs(&volume);
        assert_eq!(runs.len(), 2, "{runs:?}");
        assert!(
            runs.iter().all(|run| run.window > PREFETCH_MIN_BYTES),
            "both windows grew: {runs:?}"
        );
    }

    /// A seek outside every run is still a seek: a new run with the minimum
    /// window, and the lane's stale backlog dropped.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_read_outside_every_run_starts_a_new_one() {
        let source = Arc::new(SlowSource::default());
        let volume = sized_volume(source, 'a', 200);
        let pool = PrefetchPool::new(1).with_burst(0, 0);
        volume.attach_prefetch(&pool);
        let mut buf = [0u8; 16];
        volume.read_at(0, &mut buf).await.unwrap();
        volume.read_at(ARTICLE, &mut buf).await.unwrap();
        volume.read_at(180 * ARTICLE, &mut buf).await.unwrap();
        assert!(pool.stats().dropped > 0, "{:?}", pool.stats());
        let runs = runs(&volume);
        assert_eq!(runs.len(), 2, "{runs:?}");
        let newest = runs.iter().max_by_key(|run| run.used).unwrap();
        assert_eq!(newest.start, 180 * ARTICLE);
        assert_eq!(newest.window, PREFETCH_MIN_BYTES);
        let stats = idle(&pool).await;
        assert_eq!(
            (stats.queued, stats.in_flight, stats.streams),
            (0, 0, 0),
            "{stats:?}"
        );
    }

    /// A closed volume's lane stops taking budget turns: its queue is
    /// dropped and its feeder leaves.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_dropped_volume_leaves_the_budget() {
        let source = Arc::new(SlowSource::default());
        let pool = PrefetchPool::new(1);
        {
            let volume = volume(source.clone());
            volume.attach_prefetch(&pool);
            let mut buf = [0u8; 16];
            volume.read_at(0, &mut buf).await.unwrap();
            assert!(pool.stats().queued > 0, "{:?}", pool.stats());
        }
        let stats = idle(&pool).await;
        assert_eq!((stats.queued, stats.streams), (0, 0), "{stats:?}");
        assert!(stats.dropped > 0, "{stats:?}");
        assert!(
            source.calls.load(Ordering::SeqCst) < ARTICLES,
            "the dropped queue was not fetched"
        );
    }

    /// `stop_prefetch`, called when the last handle closes, drops the queue
    /// and the runs; the volume still reads and starts afresh.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn stop_prefetch_drops_queue_and_runs() {
        let source = Arc::new(SlowSource::default());
        let volume = volume(source);
        let pool = PrefetchPool::new(1);
        volume.attach_prefetch(&pool);
        let mut buf = [0u8; 16];
        volume.read_at(0, &mut buf).await.unwrap();
        assert!(volume.hot_article(0).is_some());
        volume.stop_prefetch();
        assert!(volume.hot_article(0).is_none(), "hot articles released");
        assert!(runs(&volume).is_empty());
        let stats = idle(&pool).await;
        assert_eq!((stats.queued, stats.streams), (0, 0), "{stats:?}");
        volume.read_at(ARTICLE, &mut buf).await.unwrap();
        assert_eq!(buf[0], 1);
        assert_eq!(runs(&volume).len(), 1);
    }

    /// WI-4491 review: a pre-warm read runs at Background and leaves the
    /// volume's prefetch state as it was: no run, no open burst, nothing
    /// queued. It returns the bytes a foreground read returns.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_warm_read_leaves_the_prefetch_state_unchanged() {
        let source = Arc::new(SlowSource::default());
        let volume = sized_volume(source.clone(), 'a', 200);
        let pool = PrefetchPool::new(4);
        volume.attach_prefetch(&pool);
        let mut warmed = [0u8; 16];
        nzbvfs_article::priority::with_class(
            nzbvfs_article::priority::FetchClass::Background,
            volume.read_span(150 * ARTICLE, &mut warmed, true),
        )
        .await
        .unwrap();
        let mut expected = [0u8; 16];
        sized_volume(source.clone(), 'a', 200)
            .read_at(150 * ARTICLE, &mut expected)
            .await
            .unwrap();
        assert_eq!(warmed, expected);
        {
            let prefetch = volume.prefetch.get().unwrap().lock().unwrap();
            assert!(prefetch.runs.is_empty(), "{:?}", prefetch.runs);
            assert!(!prefetch.burst_done);
            assert!(prefetch.started.is_empty());
            assert!(prefetch.pending.is_empty());
        }
        let stats = idle(&pool).await;
        assert_eq!((stats.queued, stats.streams), (0, 0), "{stats:?}");
        assert_eq!(stats.wasted_bytes, 0, "{stats:?}");
    }

    /// WI-4681: waste counts only articles fetched and then discarded. Every
    /// wasted byte must be one the source served, across a seek and a close.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn wasted_bytes_never_exceed_fetched_bytes() {
        let source = Arc::new(SlowSource::default());
        let volume = sized_volume(source.clone(), 'a', 200);
        let pool = PrefetchPool::new(4);
        volume.attach_prefetch(&pool);
        let mut buf = [0u8; 16];
        volume.read_at(0, &mut buf).await.unwrap();
        // Let some of the window land unread, then seek far outside it.
        settle(&source, 4).await;
        volume.read_at(150 * ARTICLE, &mut buf).await.unwrap();
        volume.stop_prefetch();
        let stats = idle(&pool).await;
        let fetched = source.completed.load(Ordering::SeqCst) as u64 * ARTICLE;
        assert!(stats.wasted_bytes > 0, "{stats:?}");
        assert!(
            stats.wasted_bytes <= fetched,
            "wasted {} > fetched {fetched}: {stats:?}",
            stats.wasted_bytes
        );
        assert_eq!(stats.wasted_bytes % ARTICLE, 0, "{stats:?}");
    }

    /// WI-4681: a planned fetch dropped before it started was never fetched,
    /// so it is not wasted, however many of them there were.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn planned_but_unfetched_bytes_are_not_wasted() {
        let source = Arc::new(SlowSource::default());
        let volume = sized_volume(source.clone(), 'a', 200);
        // One permit: the window's other articles queue behind the one in flight.
        let pool = PrefetchPool::new(1);
        volume.attach_prefetch(&pool);
        let mut buf = [0u8; 16];
        volume.read_at(0, &mut buf).await.unwrap();
        volume.stop_prefetch();
        let stats = idle(&pool).await;
        let fetched = source.completed.load(Ordering::SeqCst) as u64 * ARTICLE;
        assert!(stats.dropped >= 8, "the window never queued: {stats:?}");
        assert!(
            stats.wasted_bytes <= fetched,
            "wasted {} > fetched {fetched}: {stats:?}",
            stats.wasted_bytes
        );
        assert!(
            stats.wasted_bytes < stats.dropped * ARTICLE,
            "dropped, unfetched fetches were counted as wasted: {stats:?}"
        );
    }

    /// Every fetch but the first never completes, so the window's prefetches
    /// are planned, queued or started, and none lands.
    #[derive(Default)]
    struct StalledSource {
        calls: AtomicUsize,
    }

    impl ArticleSource for StalledSource {
        async fn fetch(&self, id: &MessageId, _hint: SizeHint) -> Result<Decoded, ArticleError> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            if !id.as_str().starts_with("<a0@") {
                std::future::pending::<()>().await;
            }
            Ok(Decoded {
                begin: 0,
                end: ARTICLE,
                data: Bytes::from(vec![0u8; ARTICLE as usize]),
                crc_ok: Some(true),
                meta: Default::default(),
            })
        }

        async fn exists(&self, _id: &MessageId) -> Presence {
            Presence::Present
        }
    }

    /// WI-4681: planned prefetches that never complete were never fetched, so
    /// none is wasted, however many the window planned. Removing the
    /// landed-only check in `abandon_pending` makes this fail.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn stalled_prefetches_are_not_wasted() {
        let source = Arc::new(StalledSource::default());
        let volume = sized_volume(source.clone(), 'a', 200);
        // One permit: the first prefetch stalls holding it, the rest queue.
        let pool = PrefetchPool::new(1);
        volume.attach_prefetch(&pool);
        let mut buf = [0u8; 16];
        volume.read_at(0, &mut buf).await.unwrap();
        for _ in 0..200 {
            if source.calls.load(Ordering::SeqCst) >= 2 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        assert!(
            source.calls.load(Ordering::SeqCst) >= 2,
            "no prefetch started"
        );
        volume.stop_prefetch();
        let stats = idle(&pool).await;
        assert!(stats.dropped >= 8, "the window never queued: {stats:?}");
        assert_eq!(
            stats.wasted_bytes, 0,
            "never-completed prefetches counted as wasted: {stats:?}"
        );
    }

    /// Articles whose decoded sizes differ from their (uniform) encoded
    /// sizes, as real yEnc posts do: the NZB estimate is off by a varying
    /// amount, so only interpolation from known spans converges.
    struct Varied {
        begins: Vec<u64>,
    }

    impl Varied {
        fn new(articles: usize) -> Self {
            let mut begins = vec![0u64];
            for n in 0..articles {
                let size = 65_536 + (n as u64 * 7_919) % 4_001 - 2_000;
                begins.push(begins[n] + size);
            }
            Varied { begins }
        }
    }

    impl ArticleSource for Varied {
        async fn fetch(&self, id: &MessageId, _hint: SizeHint) -> Result<Decoded, ArticleError> {
            let n: usize = id
                .as_str()
                .trim_start_matches(|c: char| !c.is_ascii_digit())
                .split('@')
                .next()
                .unwrap()
                .parse()
                .unwrap();
            let (begin, end) = (self.begins[n], self.begins[n + 1]);
            Ok(Decoded {
                begin,
                end,
                data: Bytes::from(vec![n as u8; (end - begin) as usize]),
                crc_ok: Some(true),
                meta: Default::default(),
            })
        }

        async fn exists(&self, _id: &MessageId) -> Presence {
            Presence::Present
        }
    }

    /// WI-4485 item 4: 500 sequential 128 KiB reads from a cold mid-file
    /// start walk at most one article per article touched, however far the
    /// NZB's encoded sizes are from the decoded extents.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn sequential_reads_locate_at_most_one_step_per_article() {
        const COUNT: usize = 2_000;
        let source = Arc::new(Varied::new(COUNT));
        let segments = (0..COUNT)
            .map(|n| SegmentRef {
                message_id: format!("<v{n}@locate.test>"),
                number: n as u32 + 1,
                encoded_bytes: 70_000,
            })
            .collect();
        let volume = Volume::new("v".into(), segments, source.clone()).unwrap();
        volume.init().await.unwrap();
        let start = source.begins[400] + 12_345;
        let read = 128 * 1024usize;
        let mut buf = vec![0u8; read];
        for n in 0..500u64 {
            let offset = start + n * read as u64;
            volume.read_at(offset, &mut buf).await.unwrap();
        }
        let first = volume.index_for(start).unwrap();
        let last = volume.index_for(start + 500 * read as u64 - 1).unwrap();
        let touched = (last - first + 1) as u64;
        let steps = volume.locate_steps.load(Ordering::Relaxed);
        // init() fetches two articles outside locate; the cold first read may
        // walk a few articles to land, every later one is exact.
        assert!(
            steps <= touched + 3,
            "{steps} locate steps for {touched} articles"
        );
    }

    /// WI-4485 item 2: the window grows with the bytes consumed, not with the
    /// number of reads, and never past the configured ceiling.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn the_window_grows_per_byte_consumed_up_to_the_configured_max() {
        let source = Arc::new(SlowSource::default());
        let volume = sized_volume(source.clone(), 'a', 200);
        volume.attach_prefetch(&PrefetchPool::new(2));
        let mut buf = [0u8; 16];
        for n in 0..10u64 {
            volume.read_at(n * 16, &mut buf).await.unwrap();
        }
        let window = runs(&volume)[0].window;
        assert!(
            window <= PREFETCH_MIN_BYTES + 160,
            "ten tiny reads doubled the window to {window}"
        );

        let capped = sized_volume(source, 'b', 200);
        capped.attach_prefetch(&PrefetchPool::new(2).with_max_window(2 * 1024 * 1024));
        for n in 0..40u64 {
            capped.read_at(n * ARTICLE, &mut buf).await.unwrap();
        }
        let window = runs(&capped)[0].window;
        assert!(window <= 2 * 1024 * 1024, "window {window} past the max");
    }

    /// WI-4485 item 2: a sequential read of 2 MiB fetches about what it
    /// consumed plus the window, not the volume.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn readahead_stays_bounded_by_the_bytes_consumed() {
        let source = Arc::new(SlowSource::default());
        let volume = sized_volume(source.clone(), 'a', 1_000);
        volume.attach_prefetch(
            &PrefetchPool::new(8)
                .with_window_floor(PREFETCH_MIN_BYTES)
                .with_burst(0, 0),
        );
        let mut buf = vec![0u8; 128 * 1024];
        for n in 0..16u64 {
            volume.read_at(n * 128 * 1024, &mut buf).await.unwrap();
        }
        settle(&source, 1).await;
        let consumed = 2 * 1024 * 1024u64;
        // The test source is not single-flight, so each read's own article
        // is fetched once more beside its prefetch.
        let bound = (2 * consumed + window_for(consumed, PREFETCH_MAX_BYTES)) / ARTICLE + 4;
        let calls = source.calls.load(Ordering::SeqCst) as u64;
        assert!(calls <= bound, "{calls} fetches for a bound of {bound}");
        assert!(calls < 200, "the window ran away: {calls}");
    }

    /// Reads mark the articles they take as no longer pending: they were
    /// useful, and only the unread rest is wasted when the run stops.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn read_articles_leave_the_pending_set() {
        let source = Arc::new(SlowSource::default());
        let volume = sized_volume(source, 'a', 100);
        volume.attach_prefetch(&PrefetchPool::new(4));
        let mut buf = [0u8; 16];
        for n in 0..4u64 {
            volume.read_at(n * ARTICLE, &mut buf).await.unwrap();
        }
        {
            let prefetch = volume.prefetch.get().unwrap().lock().unwrap();
            assert!((0..4).all(|n| !prefetch.pending.contains_key(&n)));
            assert!(prefetch.pending.contains_key(&10));
        }
        volume.stop_prefetch();
        assert!(
            volume
                .prefetch
                .get()
                .unwrap()
                .lock()
                .unwrap()
                .pending
                .is_empty()
        );
    }

    /// A latency-and-bandwidth fake: every article takes `LATENCY` to first
    /// byte, then crosses one shared 100 MB/s link. Single-flight and kept,
    /// as the caching source is in production.
    struct Link {
        cells: Mutex<HashMap<String, Arc<tokio::sync::OnceCell<Decoded>>>>,
        wire: tokio::sync::Mutex<()>,
        size: u64,
    }

    const LATENCY: Duration = Duration::from_millis(1500);
    const LINK_BPS: u64 = 100_000_000;

    impl Link {
        fn new(size: u64) -> Arc<Self> {
            Arc::new(Link {
                cells: Mutex::new(HashMap::new()),
                wire: tokio::sync::Mutex::new(()),
                size,
            })
        }
    }

    impl ArticleSource for Link {
        async fn fetch(&self, id: &MessageId, _hint: SizeHint) -> Result<Decoded, ArticleError> {
            let cell = self
                .cells
                .lock()
                .unwrap()
                .entry(id.as_str().to_string())
                .or_default()
                .clone();
            let n: u64 = id
                .as_str()
                .trim_matches(|c| c == '<' || c == '>')
                .split('@')
                .next()
                .and_then(|s| {
                    s.trim_start_matches(|c: char| !c.is_ascii_digit())
                        .parse()
                        .ok()
                })
                .unwrap();
            let size = self.size;
            let decoded = cell
                .get_or_init(|| async move {
                    tokio::time::sleep(LATENCY).await;
                    {
                        let _wire = self.wire.lock().await;
                        tokio::time::sleep(Duration::from_micros(size * 1_000_000 / LINK_BPS))
                            .await;
                    }
                    Decoded {
                        begin: n * size,
                        end: (n + 1) * size,
                        data: Bytes::from(vec![0u8; size as usize]),
                        crc_ok: Some(true),
                        meta: Default::default(),
                    }
                })
                .await;
            Ok(decoded.clone())
        }

        async fn exists(&self, _id: &MessageId) -> Presence {
            Presence::Present
        }
    }

    fn link_volume(source: Arc<Link>, tag: char, articles: usize, size: u64) -> Volume<Link> {
        let segments = (0..articles)
            .map(|n| SegmentRef {
                message_id: format!("<{tag}{n}@link.test>"),
                number: n as u32 + 1,
                encoded_bytes: size,
            })
            .collect();
        let volume = Volume::new("v".into(), segments, source).unwrap();
        volume.set_length(articles as u64 * size).unwrap();
        volume
    }

    /// WI-4490: one sequential reader, 1.5 s per article on a 100 MB/s link,
    /// sustains at least 30 MB/s.
    #[tokio::test(start_paused = true)]
    async fn one_sequential_reader_sustains_30_mb_per_second() {
        const SIZE: u64 = 750_000;
        let source = Link::new(SIZE);
        let volume = link_volume(source, 'a', 600, SIZE);
        volume.attach_prefetch(&PrefetchPool::new(192).with_burst(0, 0));
        let mut buf = vec![0u8; 1024 * 1024];
        let total = 400 * 1024 * 1024u64;
        let started = tokio::time::Instant::now();
        let mut at = 0;
        while at + buf.len() as u64 <= total {
            volume.read_at(at, &mut buf).await.unwrap();
            at += buf.len() as u64;
        }
        let rate = at as f64 / started.elapsed().as_secs_f64();
        assert!(rate >= 30e6, "sustained only {:.1} MB/s", rate / 1e6);
    }

    /// A source for the fairness test: 1 s per article, and one shared wire
    /// that caps the total rate. Counts the bytes requested.
    struct Capped {
        wire: tokio::sync::Mutex<()>,
        requested: AtomicUsize,
        size: u64,
        /// Every `fast_every`th article answers in 20 ms (a cache hit); 0 = none.
        fast_every: u64,
        /// The ordinary article latency.
        latency: Duration,
        cells: Mutex<HashMap<String, Arc<tokio::sync::OnceCell<Decoded>>>>,
    }

    impl ArticleSource for Capped {
        async fn fetch(&self, id: &MessageId, _hint: SizeHint) -> Result<Decoded, ArticleError> {
            let cell = self
                .cells
                .lock()
                .unwrap()
                .entry(id.as_str().to_string())
                .or_default()
                .clone();
            let n: u64 = id
                .as_str()
                .trim_matches(|c| c == '<' || c == '>')
                .split('@')
                .next()
                .and_then(|s| {
                    s.trim_start_matches(|c: char| !c.is_ascii_digit())
                        .parse()
                        .ok()
                })
                .unwrap();
            let size = self.size;
            let decoded = cell
                .get_or_init(|| async move {
                    self.requested.fetch_add(size as usize, Ordering::SeqCst);
                    let fast = self.fast_every != 0 && n % self.fast_every == 3;
                    tokio::time::sleep(if fast {
                        Duration::from_millis(20)
                    } else {
                        self.latency
                    })
                    .await;
                    {
                        let _wire = self.wire.lock().await;
                        // A 24 MB/s provider ceiling shared by every stream.
                        tokio::time::sleep(Duration::from_micros(size * 1_000_000 / 24_000_000))
                            .await;
                    }
                    Decoded {
                        begin: n * size,
                        end: (n + 1) * size,
                        data: Bytes::from(vec![0u8; size as usize]),
                        crc_ok: Some(true),
                        meta: Default::default(),
                    }
                })
                .await;
            Ok(decoded.clone())
        }

        async fn exists(&self, _id: &MessageId) -> Presence {
            Presence::Present
        }
    }

    /// WI-4497: twelve cold sequential readers on a capped provider. No stream
    /// gets under 0.7 x the mean rate, and the engine fetches at most 1.3 x
    /// the bytes it delivers (window overshoot and the open burst included).
    #[tokio::test(start_paused = true)]
    async fn twelve_readers_share_fairly_and_over_fetch_little() {
        twelve_readers(Duration::from_secs(1), 0).await;
    }

    /// The same defaults at 50 ms and at 3 s article latency: scheduling does
    /// not hinge on the latency being what the estimate expects.
    #[tokio::test(start_paused = true)]
    async fn twelve_readers_stay_fair_at_50ms_latency() {
        twelve_readers(Duration::from_millis(50), 0).await;
    }

    #[tokio::test(start_paused = true)]
    async fn twelve_readers_stay_fair_at_3s_latency() {
        twelve_readers(Duration::from_secs(3), 0).await;
    }

    /// The same with one article in ten answering in 20 ms, as a proxy cache
    /// hit or a joined fetch would: the fast samples must not starve anyone.
    #[tokio::test(start_paused = true)]
    async fn twelve_readers_stay_fair_with_fast_samples_mixed_in() {
        twelve_readers(Duration::from_secs(1), 10).await;
    }

    async fn twelve_readers(latency: Duration, fast_every: u64) {
        const SIZE: u64 = 750_000;
        const READERS: usize = 12;
        const BYTES: u64 = 85 * 1024 * 1024;
        let source = Arc::new(Capped {
            wire: tokio::sync::Mutex::new(()),
            requested: AtomicUsize::new(0),
            size: SIZE,
            fast_every,
            latency,
            cells: Mutex::new(HashMap::new()),
        });
        let pool = PrefetchPool::new(192);
        let tags: Vec<char> = ('a'..='l').collect();
        let mut tasks = Vec::new();
        for tag in tags.iter().take(READERS) {
            let segments = (0..120)
                .map(|n| SegmentRef {
                    message_id: format!("<{tag}{n}@capped.test>"),
                    number: n as u32 + 1,
                    encoded_bytes: SIZE,
                })
                .collect();
            let volume = Volume::new("v".into(), segments, source.clone()).unwrap();
            volume.set_length(120 * SIZE).unwrap();
            volume.attach_prefetch(&pool);
            tasks.push(tokio::spawn(async move {
                let mut buf = vec![0u8; 1024 * 1024];
                let started = tokio::time::Instant::now();
                let mut at = 0;
                while at + buf.len() as u64 <= BYTES {
                    volume.read_at(at, &mut buf).await.unwrap();
                    at += buf.len() as u64;
                }
                let rate = at as f64 / started.elapsed().as_secs_f64();
                volume.stop_prefetch();
                (rate, at)
            }));
        }
        let mut rates = Vec::new();
        let mut delivered = 0u64;
        for task in tasks {
            let (rate, at) = task.await.unwrap();
            rates.push(rate);
            delivered += at;
        }
        let _ = idle(&pool).await;
        let mean = rates.iter().sum::<f64>() / rates.len() as f64;
        let slowest = rates.iter().cloned().fold(f64::MAX, f64::min);
        let amp = source.requested.load(Ordering::SeqCst) as f64 / delivered as f64;
        let stats = pool.stats();
        assert!(
            slowest >= 0.7 * mean,
            "slowest {:.2} MB/s vs mean {:.2} MB/s: {rates:?}",
            slowest / 1e6,
            mean / 1e6
        );
        assert!(amp <= 1.3, "amplification {amp:.2}: {stats:?}");
        assert!(slowest >= 1.0e6, "slowest {:.2} MB/s", slowest / 1e6);
    }

    /// A provider that caps each connection (~0.6 MB/s), not the total: an
    /// article takes its latency plus its size over that rate, whatever else
    /// is in flight. Counts the bytes requested.
    struct PerConn {
        requested: AtomicUsize,
        size: u64,
        latency: Duration,
        cells: Mutex<HashMap<String, Arc<tokio::sync::OnceCell<Decoded>>>>,
    }

    impl ArticleSource for PerConn {
        async fn fetch(&self, id: &MessageId, _hint: SizeHint) -> Result<Decoded, ArticleError> {
            let cell = self
                .cells
                .lock()
                .unwrap()
                .entry(id.as_str().to_string())
                .or_default()
                .clone();
            let n: u64 = id
                .as_str()
                .trim_matches(|c| c == '<' || c == '>')
                .split('@')
                .next()
                .and_then(|s| {
                    s.trim_start_matches(|c: char| !c.is_ascii_digit())
                        .parse()
                        .ok()
                })
                .unwrap();
            let size = self.size;
            let decoded = cell
                .get_or_init(|| async move {
                    self.requested.fetch_add(size as usize, Ordering::SeqCst);
                    tokio::time::sleep(self.latency).await;
                    tokio::time::sleep(Duration::from_micros(size * 1_000_000 / 600_000)).await;
                    Decoded {
                        begin: n * size,
                        end: (n + 1) * size,
                        data: Bytes::from(vec![0u8; size as usize]),
                        crc_ok: Some(true),
                        meta: Default::default(),
                    }
                })
                .await;
            Ok(decoded.clone())
        }

        async fn exists(&self, _id: &MessageId) -> Presence {
            Presence::Present
        }
    }

    /// What twelve cold readers of 64 MiB each got: total delivered rate,
    /// slowest and mean stream rate, and fetched bytes over delivered.
    struct Twelve {
        total: f64,
        slowest: f64,
        mean: f64,
        amp: f64,
    }

    async fn twelve_per_connection(latency: Duration, fair: bool) -> Twelve {
        const SIZE: u64 = 750_000;
        const READERS: usize = 12;
        const BYTES: u64 = 64 * 1024 * 1024;
        let source = Arc::new(PerConn {
            requested: AtomicUsize::new(0),
            size: SIZE,
            latency,
            cells: Mutex::new(HashMap::new()),
        });
        let mut pool = PrefetchPool::new(120);
        if !fair {
            pool = pool.without_fair_share();
        }
        let mut tasks = Vec::new();
        let begun = tokio::time::Instant::now();
        for tag in ('a'..='l').take(READERS) {
            // Longer than the read, so the window can overshoot its end.
            let segments = (0..400)
                .map(|n| SegmentRef {
                    message_id: format!("<{tag}{n}@perconn.test>"),
                    number: n as u32 + 1,
                    encoded_bytes: SIZE,
                })
                .collect();
            let volume = Volume::new("v".into(), segments, source.clone()).unwrap();
            volume.set_length(400 * SIZE).unwrap();
            volume.attach_prefetch(&pool);
            tasks.push(tokio::spawn(async move {
                let mut buf = vec![0u8; 1024 * 1024];
                let started = tokio::time::Instant::now();
                let mut at = 0;
                while at + buf.len() as u64 <= BYTES {
                    volume.read_at(at, &mut buf).await.unwrap();
                    at += buf.len() as u64;
                }
                let rate = at as f64 / started.elapsed().as_secs_f64();
                volume.stop_prefetch();
                (rate, at)
            }));
        }
        let mut rates = Vec::new();
        let mut delivered = 0u64;
        for task in tasks {
            let (rate, at) = task.await.unwrap();
            rates.push(rate);
            delivered += at;
        }
        let elapsed = begun.elapsed().as_secs_f64();
        let _ = idle(&pool).await;
        Twelve {
            total: delivered as f64 / elapsed,
            slowest: rates.iter().cloned().fold(f64::MAX, f64::min),
            mean: rates.iter().sum::<f64>() / rates.len() as f64,
            amp: source.requested.load(Ordering::SeqCst) as f64 / delivered as f64,
        }
    }

    /// WI-4497 rework: against the scheduling before WI-4497 (no per-stream
    /// cap, a 64 MiB window), the fair-share scheduler delivers at least as
    /// much in total, no stream falls under 0.7 x the mean, and the engine
    /// fetches at most 1.5 x what it delivers. The same defaults throughout.
    async fn per_connection_cap(latency: Duration, floor: f64) {
        let old = twelve_per_connection(latency, false).await;
        let new = twelve_per_connection(latency, true).await;
        let mb = |v: f64| v / 1e6;
        let line = format!(
            "old: total {:.1} slowest {:.2} mean {:.2} amp {:.2}; new: total {:.1} slowest {:.2} mean {:.2} amp {:.2}",
            mb(old.total),
            mb(old.slowest),
            mb(old.mean),
            old.amp,
            mb(new.total),
            mb(new.slowest),
            mb(new.mean),
            new.amp
        );
        eprintln!("{latency:?}: {line}");
        assert!(new.total >= floor * old.total, "total rate fell: {line}");
        assert!(new.slowest >= 0.7 * new.mean, "unfair: {line}");
        assert!(new.slowest >= floor * old.slowest, "slowest fell: {line}");
        assert!(new.amp <= 1.5, "over-fetch: {line}");
    }

    #[tokio::test(start_paused = true)]
    async fn per_connection_cap_at_50ms() {
        // The baseline is the true pre-WI-4497 scheduler (cap = capacity / streams).
        // Against it fair share is ~9% slower at 50 ms latency (a known gap the
        // earlier, wrong baseline hid); hence 0.85 here and strict elsewhere.
        // The scheduler is off by default (NZBVFS_FAIR_SHARE).
        per_connection_cap(Duration::from_millis(50), 0.85).await;
    }

    #[tokio::test(start_paused = true)]
    async fn per_connection_cap_at_1s() {
        per_connection_cap(Duration::from_secs(1), 1.0).await;
    }

    #[tokio::test(start_paused = true)]
    async fn per_connection_cap_at_3s() {
        per_connection_cap(Duration::from_secs(3), 1.0).await;
    }

    /// WI-4490: the open burst makes the head read's first byte about one
    /// article's latency, and starts the tail beside the head.
    #[tokio::test(start_paused = true)]
    async fn the_open_burst_makes_head_ttfb_one_article() {
        const SIZE: u64 = 750_000;
        let source = Link::new(SIZE);
        let volume = link_volume(source.clone(), 'a', 100, SIZE);
        let pool = PrefetchPool::new(192);
        volume.attach_prefetch(&pool);
        let mut buf = vec![0u8; 4096];
        let started = tokio::time::Instant::now();
        volume.read_at(0, &mut buf).await.unwrap();
        let ttfb = started.elapsed();
        assert!(ttfb < LATENCY * 2, "head TTFB {ttfb:?}");
        // The tail's articles were started with the head: a read of the
        // volume's last 4 MiB now costs no further round trip.
        let tail = Instant::now();
        let at = 100 * SIZE - 8192;
        volume.read_at(at, &mut buf).await.unwrap();
        assert!(
            tail.elapsed() < LATENCY / 2,
            "tail read took {:?}, head {ttfb:?}",
            tail.elapsed()
        );
        let stats = pool.stats();
        assert_eq!(stats.ttfb_buckets[TTFB_COUNT], 1, "{stats:?}");
    }

    /// WI-4490 review: with the default burst on, a first read at a mid offset
    /// (resume, seek-on-open) is not queued behind the burst, on a roomy pool
    /// and on one the burst alone could fill.
    #[tokio::test(start_paused = true)]
    async fn a_mid_offset_first_read_is_not_queued_behind_the_burst() {
        const SIZE: u64 = 750_000;
        for capacity in [192usize, 4] {
            let source = Link::new(SIZE);
            let volume = link_volume(source, 'a', 400, SIZE);
            volume.attach_prefetch(&PrefetchPool::new(capacity));
            let mut buf = vec![0u8; 4096];
            let started = tokio::time::Instant::now();
            volume.read_at(200 * SIZE + 10, &mut buf).await.unwrap();
            let ttfb = started.elapsed();
            assert!(
                ttfb < LATENCY * 2,
                "capacity {capacity}: mid-offset TTFB {ttfb:?}"
            );
        }
    }

    /// WI-4503: with burst-at-read on, the head burst starts at the first
    /// read's offset; off, it is the file's head, as before.
    #[tokio::test(start_paused = true)]
    async fn the_head_burst_follows_the_first_read_when_asked() {
        const SIZE: u64 = 750_000;
        for at_read in [true, false] {
            let source = Link::new(SIZE);
            let volume = link_volume(source.clone(), 'a', 400, SIZE);
            volume.attach_prefetch(&PrefetchPool::new(192).with_burst_at_read(at_read));
            let mut buf = vec![0u8; 4096];
            volume.read_at(200 * SIZE + 10, &mut buf).await.unwrap();
            tokio::time::sleep(LATENCY * 60).await;
            let fetched: Vec<u64> = source
                .cells
                .lock()
                .unwrap()
                .keys()
                .map(|key| {
                    key.trim_matches(|c: char| !c.is_ascii_digit() && c != '@')
                        .split('@')
                        .next()
                        .unwrap()
                        .trim_start_matches(|c: char| !c.is_ascii_digit())
                        .parse()
                        .unwrap()
                })
                .collect();
            let head_fetched = fetched.iter().any(|n| *n < 100);
            let burst_at_read = fetched.iter().any(|n| (205..240).contains(n));
            assert_eq!(head_fetched, !at_read, "at_read={at_read}: {fetched:?}");
            assert!(burst_at_read, "at_read={at_read}: {fetched:?}");
        }
    }

    /// WI-4490 review: a seek while the tail burst is still running gets its
    /// own article in about one latency.
    #[tokio::test(start_paused = true)]
    async fn a_seek_during_the_tail_burst_is_not_queued_behind_it() {
        const SIZE: u64 = 750_000;
        for capacity in [192usize, 4] {
            let source = Link::new(SIZE);
            let volume = link_volume(source, 'a', 400, SIZE);
            volume.attach_prefetch(&PrefetchPool::new(capacity));
            let mut buf = vec![0u8; 4096];
            volume.read_at(0, &mut buf).await.unwrap();
            // The burst is still in flight; seek far away.
            let started = tokio::time::Instant::now();
            volume.read_at(250 * SIZE + 10, &mut buf).await.unwrap();
            let ttfb = started.elapsed();
            assert!(
                ttfb < LATENCY * 2,
                "capacity {capacity}: seek TTFB {ttfb:?}"
            );
        }
    }

    /// WI-4490: two sequential streams split the in-flight budget fairly.
    #[tokio::test(start_paused = true)]
    async fn two_streams_split_the_budget_fairly() {
        const SIZE: u64 = 750_000;
        let source = Link::new(SIZE);
        let pool = PrefetchPool::new(128)
            .with_burst(0, 0)
            .with_window_floor(64 << 20);
        let a = link_volume(source.clone(), 'a', 400, SIZE);
        let b = link_volume(source.clone(), 'b', 400, SIZE);
        a.attach_prefetch(&pool);
        b.attach_prefetch(&pool);
        let read = |volume: Volume<Link>| async move {
            let mut buf = vec![0u8; 1024 * 1024];
            let mut at = 0;
            while at + (buf.len() as u64) <= 150 * 1024 * 1024 {
                volume.read_at(at, &mut buf).await.unwrap();
                at += buf.len() as u64;
            }
            at
        };
        let started = tokio::time::Instant::now();
        let (ta, tb) = tokio::join!(
            async {
                let n = read(a).await;
                (n, started.elapsed())
            },
            async {
                let n = read(b).await;
                (n, started.elapsed())
            }
        );
        let ra = ta.0 as f64 / ta.1.as_secs_f64();
        let rb = tb.0 as f64 / tb.1.as_secs_f64();
        let ratio = ra.max(rb) / ra.min(rb);
        assert!(ratio < 1.5, "unfair split: {ra:.0} vs {rb:.0} B/s");
        assert!(ra + rb >= 30e6, "{ra:.0} + {rb:.0}");
    }

    /// WI-4490: a stream never holds more than its in-flight cap.
    #[tokio::test(start_paused = true)]
    async fn a_stream_is_capped_at_its_inflight_limit() {
        const SIZE: u64 = 750_000;
        let source = Link::new(SIZE);
        let pool = PrefetchPool::new(192)
            .with_burst(0, 0)
            .with_stream_inflight(10);
        let volume = link_volume(source, 'a', 400, SIZE);
        volume.attach_prefetch(&pool);
        let mut buf = vec![0u8; 1024 * 1024];
        let mut peak = 0;
        let mut at = 0;
        for _ in 0..40 {
            volume.read_at(at, &mut buf).await.unwrap();
            at += buf.len() as u64;
            peak = peak.max(pool.stats().in_flight);
        }
        assert!(peak <= 10, "peak {peak} in flight over the cap of 10");
        assert!(peak > 1);
    }

    /// WI-4504: a source with `slots` connections and one second per article,
    /// behind the fetch-priority wrapper. Records when each article finished.
    #[derive(Clone)]
    struct Slots {
        gate: Arc<tokio::sync::Semaphore>,
        done: Arc<Mutex<HashMap<String, Instant>>>,
    }

    impl ArticleSource for Slots {
        async fn fetch(&self, id: &MessageId, hint: SizeHint) -> Result<Decoded, ArticleError> {
            let _slot = self.gate.acquire().await.unwrap();
            tokio::time::sleep(Duration::from_secs(1)).await;
            self.done
                .lock()
                .unwrap()
                .insert(id.as_str().to_string(), Instant::now());
            let n: u64 = id
                .as_str()
                .trim_matches(|c| c == '<' || c == '>')
                .split('@')
                .next()
                .and_then(|s| {
                    s.trim_start_matches(|c: char| !c.is_ascii_digit())
                        .parse()
                        .ok()
                })
                .unwrap();
            let size = hint.encoded_bytes.unwrap_or(750_000);
            Ok(Decoded {
                begin: n * size,
                end: (n + 1) * size,
                data: Bytes::from(vec![0u8; size as usize]),
                crc_ok: Some(true),
                meta: Default::default(),
            })
        }

        async fn exists(&self, _id: &MessageId) -> Presence {
            Presence::Present
        }
    }

    /// Open 12 volumes at once on a 6-slot source. Returns, per volume in open
    /// order, when its startup set (articles 0..=k) finished, relative to the
    /// start.
    async fn twelve_opens(startup: usize, k: usize, slots: usize) -> Vec<Duration> {
        const SIZE: u64 = 750_000;
        let done = Arc::new(Mutex::new(HashMap::new()));
        let source = Arc::new(nzbvfs_article::PriorityArticleSource::new(
            Slots {
                gate: Arc::new(tokio::sync::Semaphore::new(slots)),
                done: done.clone(),
            },
            slots,
        ));
        let pool = PrefetchPool::new(192)
            .with_burst_at_read(true)
            .with_startup_articles(startup);
        let started = Instant::now();
        let mut tasks = Vec::new();
        for n in 0..12usize {
            let tag = char::from(b'a' + n as u8);
            let segments = (0..100)
                .map(|i| SegmentRef {
                    message_id: format!("<{tag}{i}@slots.test>"),
                    number: i as u32 + 1,
                    encoded_bytes: SIZE,
                })
                .collect();
            let volume = Volume::new("v".into(), segments, source.clone()).unwrap();
            volume.set_length(100 * SIZE).unwrap();
            volume.attach_prefetch(&pool);
            tasks.push(tokio::spawn(async move {
                let mut buf = vec![0u8; 4096];
                volume.read_at(0, &mut buf).await.unwrap();
                volume
            }));
            // Fix the open order.
            tokio::task::yield_now().await;
        }
        tokio::time::sleep(Duration::from_secs(300)).await;
        let mut volumes = Vec::new();
        for task in tasks {
            volumes.push(task.await.unwrap());
        }
        let done = done.lock().unwrap();
        (0..12usize)
            .map(|n| {
                let tag = char::from(b'a' + n as u8);
                (0..=k)
                    .map(|i| done[&format!("<{tag}{i}@slots.test>")])
                    .max()
                    .unwrap()
                    - started
            })
            .collect()
    }

    /// WI-4504: with 12 simultaneous opens, every startup set completes within
    /// about ceil(12 x (K+1) / slots) article times, and earlier opens finish
    /// first.
    #[tokio::test(start_paused = true)]
    async fn startup_sets_finish_fifo_within_the_bound() {
        let (k, slots) = (4usize, 6usize);
        let times = twelve_opens(k, k, slots).await;
        let bound = Duration::from_secs((12 * (k as u64 + 1)).div_ceil(slots as u64) + k as u64);
        for (n, time) in times.iter().enumerate() {
            assert!(*time <= bound, "open {n} took {time:?}, bound {bound:?}");
        }
        assert!(
            times.windows(2).all(|pair| pair[0] <= pair[1]),
            "not FIFO: {times:?}"
        );
        assert!(times[0] < times[11], "all finished together: {times:?}");
    }

    /// WI-4504: off, the whole burst stays urgent and no startup set is
    /// planned.
    #[tokio::test(start_paused = true)]
    async fn with_startup_off_the_burst_plan_is_unchanged() {
        const SIZE: u64 = 750_000;
        for (startup, want_startup) in [(0usize, false), (4, true)] {
            let source = Link::new(SIZE);
            let volume = link_volume(source, 'a', 100, SIZE);
            volume.attach_prefetch(
                &PrefetchPool::new(192)
                    .with_burst_at_read(true)
                    .with_startup_articles(startup),
            );
            let plan = volume.plan_readahead(10 * SIZE, 10 * SIZE + 4096).unwrap();
            let burst = plan.burst.unwrap();
            assert_eq!(burst[2] != (1, 0), want_startup, "{burst:?}");
            if want_startup {
                assert_eq!(burst[2], (10, 14));
                assert_eq!(burst[0].0, 15);
            } else {
                assert_eq!(burst[0].0, 10);
            }
        }
    }

    #[derive(Clone, Copy)]
    enum Film {
        Requested,
        /// Another reader of the same volume is a scan, ranked after it.
        SharedWithAScan,
        /// Opened as background, promoted 3 s later.
        Promoted,
    }

    /// A scan and then a film on four slots: how many articles each fetched
    /// in the ten seconds after the film was requested (or promoted).
    async fn scan_then_film(kind: Film) -> (usize, usize) {
        use nzbvfs_article::priority::FetchClass;
        const SIZE: u64 = 750_000;
        let done = Arc::new(Mutex::new(HashMap::new()));
        let source = Arc::new(nzbvfs_article::PriorityArticleSource::new(
            Slots {
                gate: Arc::new(tokio::sync::Semaphore::new(4)),
                done: done.clone(),
            },
            4,
        ));
        let pool = PrefetchPool::new(8)
            .with_burst_at_read(true)
            .with_startup_articles(4);
        let open = |tag: char| {
            let segments = (0..400)
                .map(|i| SegmentRef {
                    message_id: format!("<{tag}{i}@slots.test>"),
                    number: i as u32 + 1,
                    encoded_bytes: SIZE,
                })
                .collect();
            let volume = Volume::new("v".into(), segments, source.clone()).unwrap();
            volume.set_length(400 * SIZE).unwrap();
            volume.attach_prefetch(&pool);
            volume
        };
        let fetched = |tag: char, since: Instant| {
            done.lock()
                .unwrap()
                .iter()
                .filter(|(id, at)| id.starts_with(&format!("<{tag}")) && **at > since)
                .count()
        };
        let playing = Arc::new(std::sync::atomic::AtomicBool::new(!matches!(
            kind,
            Film::Promoted
        )));
        let mut buf = vec![0u8; 4096];
        let scan = open('s');
        scan.set_speculation("scan", Arc::new(|| FetchClass::Background));
        scan.read_at(0, &mut buf).await.unwrap();
        tokio::time::sleep(Duration::from_secs(3)).await;
        let mut since = Instant::now();
        let film = open('f');
        let flag = playing.clone();
        film.set_speculation(
            "film",
            Arc::new(move || {
                if flag.load(Ordering::SeqCst) {
                    FetchClass::Readahead
                } else {
                    FetchClass::Background
                }
            }),
        );
        if matches!(kind, Film::SharedWithAScan) {
            film.set_speculation("episode 2", Arc::new(|| FetchClass::Background));
        }
        film.read_at(0, &mut buf).await.unwrap();
        if matches!(kind, Film::Promoted) {
            tokio::time::sleep(Duration::from_secs(3)).await;
            playing.store(true, Ordering::SeqCst);
            since = Instant::now();
        }
        tokio::time::sleep(Duration::from_secs(10)).await;
        let counts = (fetched('f', since), fetched('s', since));
        drop(scan);
        counts
    }

    /// WI-6419: a scan's queued read-ahead must not delay a stream that is
    /// requested after it, whether for a slot at the client or for a permit
    /// of the prefetch budget.
    #[tokio::test(start_paused = true)]
    async fn a_requested_stream_goes_ahead_of_a_scans_read_ahead() {
        let (film, scan) = scan_then_film(Film::Requested).await;
        // Four slots for ten one-second articles.
        assert!(film >= 30 && scan <= 6, "film {film}, scan {scan}");
    }

    #[tokio::test(start_paused = true)]
    async fn a_shared_volume_takes_its_best_readers_rank() {
        let (film, scan) = scan_then_film(Film::SharedWithAScan).await;
        assert!(film >= 30 && scan <= 6, "film {film}, scan {scan}");
    }

    #[tokio::test(start_paused = true)]
    async fn a_promoted_stream_takes_its_queued_read_ahead_with_it() {
        let (film, scan) = scan_then_film(Film::Promoted).await;
        assert!(film >= 30 && scan <= 6, "film {film}, scan {scan}");
    }

    /// The deployed shape: the segment cache behind the source.
    struct Cached(nzbvfs_cache::Fetcher<SlowSource>);

    impl ArticleSource for Cached {
        async fn fetch(&self, id: &MessageId, hint: SizeHint) -> Result<Decoded, ArticleError> {
            self.0.get(id, hint).await
        }

        async fn exists(&self, _id: &MessageId) -> Presence {
            Presence::Present
        }
    }

    /// WI-6419: read-ahead ranked behind queues in the intake class, whose
    /// checks are not cached. The read-ahead must be, or the player downloads
    /// it all again.
    #[tokio::test]
    async fn read_ahead_ranked_behind_is_served_from_the_cache() {
        use nzbvfs_article::priority::FetchClass;
        // More than the fetcher keeps in memory.
        const COUNT: usize = 40;
        for class in [FetchClass::Intake, FetchClass::Background] {
            let dir = tempfile::tempdir().unwrap();
            let cache = Arc::new(
                nzbvfs_cache::SegmentCache::open(nzbvfs_cache::CacheConfig::new(
                    dir.path().join("cache"),
                    64 * 1024 * 1024,
                ))
                .unwrap(),
            );
            let source = Arc::new(Cached(nzbvfs_cache::Fetcher::new(
                SlowSource::default(),
                cache,
            )));
            let volume = sized_volume(source.clone(), 'a', COUNT);
            volume.set_length(COUNT as u64 * ARTICLE).unwrap();
            volume.attach_prefetch(&PrefetchPool::new(8));
            volume.set_speculation("film", Arc::new(move || class));
            let calls = || source.0.source().calls.load(Ordering::SeqCst);
            let mut buf = vec![0u8; ARTICLE as usize];
            volume.read_at(0, &mut buf).await.unwrap();
            tokio::time::timeout(Duration::from_secs(20), async {
                while source.0.source().completed.load(Ordering::SeqCst) < COUNT {
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
            })
            .await
            .expect("read-ahead never finished");
            // Let the last insert land.
            tokio::time::sleep(Duration::from_millis(200)).await;
            let fetched = calls();
            for n in 1..COUNT {
                volume.read_at(n as u64 * ARTICLE, &mut buf).await.unwrap();
            }
            assert_eq!(calls(), fetched, "{class:?} read-ahead was fetched again");
        }
    }
}
