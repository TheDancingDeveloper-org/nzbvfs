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
use crate::prefetch::{Lane, PrefetchPool};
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
}

/// The window a fresh, or freshly seeked, reader prefetches.
pub const PREFETCH_MIN_BYTES: u64 = 4 * 1024 * 1024;
/// The window sequential reads grow to.
pub const PREFETCH_MAX_BYTES: u64 = 64 * 1024 * 1024;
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
}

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
}

impl Prefetch {
    /// Drop the queue and forget every run: the readers have gone.
    fn stop(&mut self) {
        self.lane.clear();
        self.runs.clear();
        self.started.clear();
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
            }),
            repair: OnceLock::new(),
            repaired: Arc::new(Mutex::new(HashMap::new())),
            prefetch: OnceLock::new(),
        })
    }

    /// Attach the release's repair session. Called once, after the layout and
    /// the parity set are both known; a volume with no session behaves exactly
    /// as it did before repair existed.
    pub fn attach_repair(&self, session: Arc<RepairSession<S>>) {
        let _ = self.repair.set(session);
    }

    /// Turn on background readahead from the shared `pool`. Only worth it
    /// when the source keeps what it fetches (the segment cache); without one
    /// the prefetched bytes would be discarded.
    pub fn attach_prefetch(&self, pool: &PrefetchPool) {
        let _ = self.prefetch.set(Mutex::new(Prefetch {
            lane: pool.lane(),
            runs: Vec::new(),
            tick: 0,
            started: HashSet::new(),
        }));
    }

    /// Drop this volume's queued readahead and its runs, when no open handle
    /// reads it any more. The volume stays usable; the next read starts a
    /// new run.
    pub fn stop_prefetch(&self) {
        if let Some(prefetch) = self.prefetch.get()
            && let Ok(mut prefetch) = prefetch.lock()
        {
            prefetch.stop();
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
        let Ok(mut prefetch) = prefetch.lock() else {
            return None;
        };
        prefetch.tick += 1;
        let tick = prefetch.tick;
        let (plan_end, seek) = match prefetch.runs.iter_mut().find(|run| run.covers(offset)) {
            Some(run) => {
                if end > run.expected {
                    run.window = run.window.saturating_mul(2).min(PREFETCH_MAX_BYTES);
                    run.expected = end;
                }
                run.used = tick;
                (run.expected.saturating_add(run.window), false)
            }
            None => {
                // A seek. Abort what the old position still has running, so
                // the read at this one is not queued behind it.
                prefetch.started.clear();
                prefetch.lane.clear();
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
                    window: PREFETCH_MIN_BYTES,
                    used: tick,
                });
                (end.saturating_add(PREFETCH_MIN_BYTES), true)
            }
        };
        let length = self.length().unwrap_or(0);
        let last_byte = plan_end.min(length).saturating_sub(1);
        let (Ok(first), Ok(last)) = (self.index_for(offset), self.index_for(last_byte)) else {
            return None;
        };
        // An estimate can land one article off either way; widen by one.
        let first = first.saturating_sub(1);
        let last = (last + 1).min(self.segments.len().saturating_sub(1));
        Some(Readahead { first, last, seek })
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
            prefetch.lane.push((id, hint), &self.source, &handle);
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
    pub async fn read_at(&self, mut offset: u64, buf: &mut [u8]) -> Result<(), ReadError> {
        if buf.is_empty() {
            return Ok(());
        }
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
        let mut deferred = match self.plan_readahead(offset, end) {
            Some(plan) if plan.seek => Some(plan),
            Some(plan) => {
                self.queue_readahead(plan);
                None
            }
            None => None,
        };
        let mut filled = 0usize;
        while offset < end {
            let located = std::time::Instant::now();
            let (index, span, decoded) = self.locate(offset).await?;
            nzbvfs_article::telemetry::global().phase(Phase::Locate, located.elapsed());
            if let Some(plan) = deferred.take() {
                self.queue_readahead(plan);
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

    /// The last `max` bytes of the volume, assembled from whole articles.
    pub async fn tail(&self, max: usize) -> Result<(u64, Vec<u8>), OpenError> {
        if self.segments.is_empty() {
            return Err(invalid(format!("volume {:?} has no segments", self.name)));
        }
        let mut decoded_articles = Vec::new();
        let mut total = 0usize;
        let mut index = self.segments.len();
        while index > 0 {
            index -= 1;
            let (span, decoded) = self.fetch_index(index).await?;
            total = total.saturating_add(decoded.data.len());
            decoded_articles.push((span, decoded));
            if span.begin == 0 || total >= max {
                break;
            }
        }
        decoded_articles.reverse();
        let start = decoded_articles
            .first()
            .map(|(span, _)| span.begin)
            .unwrap_or(0);
        let total: usize = decoded_articles
            .iter()
            .map(|(_, decoded)| decoded.data.len())
            .sum();
        let skip = total.saturating_sub(max);
        let mut out = Vec::with_capacity(total.saturating_sub(skip));
        for (_, decoded) in decoded_articles {
            out.extend_from_slice(&decoded.data);
        }
        if skip > 0 && skip < out.len() {
            out.drain(..skip);
        } else if skip >= out.len() {
            out.clear();
        }
        Ok((start.saturating_add(skip as u64), out))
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
        let deadline = session.deadline();
        let counters = session.counters().clone();
        let repaired = self.repaired.clone();
        let mut task = tokio::spawn(async move {
            let outcome = session.repair(name, index).await;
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
            Ok(Ok(Err(failure))) => Err(ReadError::Repair {
                detail: failure.to_string(),
            }),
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
    async fn locate(&self, offset: u64) -> Result<(usize, Span, Decoded), ReadError> {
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
            let (span, decoded) = self.fetch_with_repair(index).await?;
            if span.begin <= offset && offset < span.end {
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

    fn estimate_index(&self, offset: u64) -> Result<usize, ReadError> {
        if self.segments.is_empty() {
            return Err(ReadError::InvalidLayout {
                detail: format!("volume {:?} has no segments", self.name),
            });
        }
        let ratio = {
            let state = self.lock_state()?;
            state.ratio.unwrap_or_else(|| {
                if self.total_encoded > 0 && state.length > 0 {
                    state.length as f64 / self.total_encoded as f64
                } else {
                    1.0
                }
            })
        }
        .max(f64::MIN_POSITIVE);
        let target = (offset as f64 / ratio) as u64;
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

    const ARTICLE: u64 = 64 * 1024;
    const ARTICLES: usize = 20;

    /// Article `n` covers `[n*ARTICLE, (n+1)*ARTICLE)`. Each fetch takes a
    /// while, so concurrent fetches overlap and can be counted.
    #[derive(Default)]
    struct SlowSource {
        calls: AtomicUsize,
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
    fn sized_volume(source: Arc<SlowSource>, tag: char, articles: usize) -> Volume<SlowSource> {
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
        let pool = PrefetchPool::new(4);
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
        let pool = PrefetchPool::new(1);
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
        volume.stop_prefetch();
        assert!(runs(&volume).is_empty());
        let stats = idle(&pool).await;
        assert_eq!((stats.queued, stats.streams), (0, 0), "{stats:?}");
        volume.read_at(ARTICLE, &mut buf).await.unwrap();
        assert_eq!(buf[0], 1);
        assert_eq!(runs(&volume).len(), 1);
    }
}
