//! Fetch priority (WI-4501): urgent requests go to the client before
//! read-ahead, queued read-ahead can be promoted or dropped.
//!
//! The NNTP clients all queue first in, first out, so one stream's urgent
//! article (a reader is blocked on it) can sit behind other streams'
//! speculative read-ahead. [`PriorityArticleSource`] wraps any
//! [`ArticleSource`] and decides what reaches the client:
//!
//! * **Intake.** [`FetchClass::Intake`] (intake completeness STATs, which a
//!   Sonarr/Radarr job waits on) sits between read-ahead and background. It
//!   keeps a guaranteed minimum share of the slots (a quarter, at least one)
//!   even while read-ahead is queued, because read-ahead is then held back to
//!   leave that share free; and it runs ahead of background in any idle slot.
//!   It never takes the urgent reserve.
//! * **Background.** Below intake sits [`FetchClass::Background`] (the
//!   auditor, backfill and intake STATs). Background work is admitted only
//!   while no read-ahead is queued, and only into slots outside the urgent
//!   reserve, so it can never delay playback or read-ahead.
//! * **Two classes.** A request is [`FetchClass::Urgent`] unless the calling
//!   task was tagged [`FetchClass::Readahead`] with [`with_class`]. Urgent
//!   requests go straight to the client. Read-ahead waits in the wrapper's
//!   queue and is admitted only while fewer than `cap` read-ahead requests
//!   are in flight.
//! * **Reserve.** While an urgent request is in flight, `cap` leaves
//!   `reserve` slots free for urgent ones (10% of the slots, at least 2).
//!   With no urgent request in flight, read-ahead may use every slot, so the
//!   wrapper never idles a connection. There are no latency constants: the
//!   cap follows the queue state.
//! * **Promotion.** An urgent request for an article that is queued as
//!   read-ahead promotes that entry; the two share one fetch.
//! * **Cancellation.** Dropping a queued read-ahead future (the stream
//!   sought or closed) removes it from the queue unfetched. A request already
//!   handed to the client runs on.

use std::collections::{HashMap, VecDeque};
use std::future::Future;
use std::sync::atomic::{AtomicU8, AtomicU32, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, Instant};

use tokio::sync::{Notify, watch};

use crate::{ArticleError, ArticleSource, Decoded, MessageId, Presence, SizeHint};

/// Which queue a fetch belongs in.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FetchClass {
    /// A reader is waiting on this article, or it is the open-time head/tail.
    Urgent,
    /// Speculative: nobody is waiting yet.
    Readahead,
    /// User-facing intake checks: a minimum share of slots even while
    /// read-ahead is queued, and ahead of [`FetchClass::Background`].
    Intake,
    /// Housekeeping that nobody waits on: runs only in slots that urgent and
    /// read-ahead work leave idle, and never in the urgent reserve.
    Background,
}

tokio::task_local! {
    static CLASS: FetchClass;
}

/// Run `future` with every article fetch it makes tagged `class`.
pub async fn with_class<F: Future>(class: FetchClass, future: F) -> F::Output {
    CLASS.scope(class, future).await
}

/// A class that may change while a fetch waits for a slot (WI-6419).
pub type LiveClass = Arc<dyn Fn() -> FetchClass + Send + Sync>;

tokio::task_local! {
    static LIVE: LiveClass;
}

/// How often a queued fetch with a [`LiveClass`] asks for it again.
const RECLASS_EVERY: Duration = Duration::from_millis(250);

/// Like [`with_class`], but a fetch still queued moves to the queue of the
/// class `live` answers now, so a promoted stream's read-ahead does not stay
/// behind.
pub async fn with_live_class<F: Future>(live: LiveClass, future: F) -> F::Output {
    let class = live();
    LIVE.scope(live, CLASS.scope(class, future)).await
}

/// Whether the calling task is a ranked read-ahead ([`with_live_class`]):
/// its article is wanted later, whatever class it queues in, so it must be
/// kept. An intake check in the same class is not.
pub fn is_read_ahead() -> bool {
    LIVE.try_with(|_| ()).is_ok()
}

/// The class of the calling task; untagged work is urgent.
pub fn current_class() -> FetchClass {
    CLASS.try_with(|class| *class).unwrap_or(FetchClass::Urgent)
}

/// WI-4527: what one player read's own fetches did in the wrapper. The FUSE
/// layer scopes a read with [`with_trace`] and logs the summary when the read
/// fails, so an EIO names the class it ran in and how long it queued.
///
/// Only fetches made on the read's own task are seen; articles a read waits
/// on that the prefetcher fetches on its own tasks are not.
///
/// Plain atomics, no lock and no allocation: the trace is the task-local
/// value itself (see [`with_trace`]).
#[derive(Debug, Default)]
pub struct ReadTrace {
    fetches: AtomicU32,
    /// Fetches still waiting for admission (so far, if the read gave up).
    unadmitted: AtomicU32,
    max_wait_ns: AtomicU64,
    /// Bit per class, in [`class_index`] order.
    classes: AtomicU8,
}

/// A [`ReadTrace`] at one instant.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct TraceSummary {
    pub fetches: u32,
    pub unadmitted: u32,
    pub max_wait: Duration,
    /// Classes seen, in the order urgent, read-ahead, intake, background.
    pub classes: [bool; 4],
}

impl TraceSummary {
    /// The classes seen, such as `urgent` or `urgent+readahead`; `none` when
    /// the read made no fetch of its own.
    pub fn class_label(&self) -> String {
        let names: Vec<&str> = crate::telemetry::PRIORITY_CLASSES
            .iter()
            .zip(self.classes)
            .filter_map(|(name, seen)| seen.then_some(*name))
            .collect();
        if names.is_empty() {
            "none".to_string()
        } else {
            names.join("+")
        }
    }
}

impl ReadTrace {
    fn summary(&self) -> TraceSummary {
        let mask = self.classes.load(Ordering::Relaxed);
        TraceSummary {
            fetches: self.fetches.load(Ordering::Relaxed),
            unadmitted: self.unadmitted.load(Ordering::Relaxed),
            max_wait: Duration::from_nanos(self.max_wait_ns.load(Ordering::Relaxed)),
            classes: std::array::from_fn(|i| mask & (1 << i) != 0),
        }
    }

    fn begin(&self, class: FetchClass) {
        self.fetches.fetch_add(1, Ordering::Relaxed);
        self.unadmitted.fetch_add(1, Ordering::Relaxed);
        self.classes
            .fetch_or(1 << class_index(class), Ordering::Relaxed);
    }

    fn admitted(&self, wait: Duration) {
        let _ = self
            .unadmitted
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |n| n.checked_sub(1));
        self.gave_up(wait);
    }

    fn gave_up(&self, wait: Duration) {
        let ns = u64::try_from(wait.as_nanos()).unwrap_or(u64::MAX);
        self.max_wait_ns.fetch_max(ns, Ordering::Relaxed);
    }
}

fn class_index(class: FetchClass) -> usize {
    match class {
        FetchClass::Urgent => 0,
        FetchClass::Readahead => 1,
        FetchClass::Intake => 2,
        FetchClass::Background => 3,
    }
}

tokio::task_local! {
    static TRACE: ReadTrace;
}

/// Run `future` with the fetches it makes on this task recorded, and return
/// its output with the trace's summary. The trace lives in the task-local
/// slot, so a read costs no allocation.
pub async fn with_trace<F: Future>(future: F) -> (F::Output, TraceSummary) {
    TRACE
        .scope(ReadTrace::default(), async {
            let output = future.await;
            (output, TRACE.with(ReadTrace::summary))
        })
        .await
}

/// Records a request's wait in the calling task's trace; if dropped before
/// admission (the read timed out while queued) it records the wait so far.
struct TraceGuard {
    traced: bool,
    queued_at: tokio::time::Instant,
    admitted: bool,
}

impl TraceGuard {
    fn start(class: FetchClass) -> Self {
        let traced = TRACE.try_with(|trace| trace.begin(class)).is_ok();
        TraceGuard {
            traced,
            queued_at: tokio::time::Instant::now(),
            admitted: false,
        }
    }

    fn admit(&mut self) {
        if self.traced {
            let wait = self.queued_at.elapsed();
            let _ = TRACE.try_with(|trace| trace.admitted(wait));
        }
        self.admitted = true;
    }
}

impl Drop for TraceGuard {
    fn drop(&mut self) {
        if self.traced && !self.admitted {
            let wait = self.queued_at.elapsed();
            let _ = TRACE.try_with(|trace| trace.gave_up(wait));
        }
    }
}

/// A point-in-time copy of one wrapper's counters.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct PriorityStats {
    /// Queued read-ahead requests that became urgent.
    pub promotions: u64,
    /// Queued read-ahead requests dropped before they were fetched.
    pub cancellations: u64,
    /// Read-ahead requests handed to the client.
    pub readahead_dispatched: u64,
    /// Urgent requests handed to the client.
    pub urgent_dispatched: u64,
    /// Background requests handed to the client.
    pub background_dispatched: u64,
    /// Intake requests handed to the client.
    pub intake_dispatched: u64,
}

// An entry's place in the wrapper.
const QUEUED: u8 = 0; // read-ahead, waiting for a slot
const ADMITTED: u8 = 1; // read-ahead, handed to the client
const PROMOTED: u8 = 2; // was queued, a reader now waits on it
const DIRECT: u8 = 3; // urgent from the start
const BG_QUEUED: u8 = 4; // background, waiting for an idle slot
const BG_ADMITTED: u8 = 5; // background, handed to the client
const IN_QUEUED: u8 = 6; // intake, waiting for a slot
const IN_ADMITTED: u8 = 7; // intake, handed to the client

fn queued(phase: u8) -> bool {
    phase == QUEUED || phase == BG_QUEUED || phase == IN_QUEUED
}

fn admitted_non_urgent(phase: u8) -> bool {
    phase == ADMITTED || phase == BG_ADMITTED || phase == IN_ADMITTED
}

struct Entry {
    seq: u64,
    phase: AtomicU8,
    wake: Notify,
}

struct Flight {
    entry: Arc<Entry>,
    result: watch::Sender<Option<Result<Decoded, ArticleError>>>,
}

#[derive(Default)]
struct State {
    next_seq: u64,
    readahead_inflight: usize,
    urgent_inflight: usize,
    background_inflight: usize,
    intake_inflight: usize,
    queue: VecDeque<Arc<Entry>>,
    bg_queue: VecDeque<Arc<Entry>>,
    intake_queue: VecDeque<Arc<Entry>>,
    flights: HashMap<MessageId, Arc<Flight>>,
}

struct Shared {
    slots: usize,
    reserve: usize,
    state: Mutex<State>,
    promotions: AtomicU64,
    cancellations: AtomicU64,
    readahead_dispatched: AtomicU64,
    urgent_dispatched: AtomicU64,
    background_dispatched: AtomicU64,
    intake_dispatched: AtomicU64,
}

impl Shared {
    fn lock(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// How many read-ahead requests may be with the client now.
    fn cap(&self, state: &State) -> usize {
        if state.urgent_inflight > 0 {
            self.slots.saturating_sub(self.reserve).max(1)
        } else {
            self.slots
        }
    }

    /// WI-4526: admitted and queued counts per class and the computed limits.
    fn snapshot(&self) -> crate::telemetry::PrioritySnapshot {
        let state = self.lock();
        crate::telemetry::PrioritySnapshot {
            inflight: [
                state.urgent_inflight,
                state.readahead_inflight,
                state.intake_inflight,
                state.background_inflight,
            ],
            queued: [
                0,
                state.queue.len(),
                state.intake_queue.len(),
                state.bg_queue.len(),
            ],
            slots: self.slots,
            reserve: self.reserve,
            intake_min: (self.slots / 4).max(1),
            cap: self.cap(&state),
        }
    }

    /// Move a queued entry to the queue of `class`.
    fn requeue(&self, entry: &Arc<Entry>, class: FetchClass) {
        let to = match class {
            FetchClass::Urgent | FetchClass::Readahead => QUEUED,
            FetchClass::Intake => IN_QUEUED,
            FetchClass::Background => BG_QUEUED,
        };
        let mut state = self.lock();
        let from = entry.phase.load(Ordering::SeqCst);
        if !queued(from) || from == to {
            return;
        }
        let seq = entry.seq;
        state.queue.retain(|entry| entry.seq != seq);
        state.intake_queue.retain(|entry| entry.seq != seq);
        state.bg_queue.retain(|entry| entry.seq != seq);
        entry.phase.store(to, Ordering::SeqCst);
        match to {
            QUEUED => state.queue.push_back(entry.clone()),
            IN_QUEUED => state.intake_queue.push_back(entry.clone()),
            _ => state.bg_queue.push_back(entry.clone()),
        }
        self.pump(&mut state);
    }

    /// Admit queued work while there is room: read-ahead first, oldest
    /// first, then background into slots that remain.
    fn pump(&self, state: &mut State) {
        let cap = self.cap(state);
        // Intake's guaranteed share: while intake work exists, read-ahead
        // leaves that many slots to it, so a saturated read-ahead queue
        // cannot starve intake.
        let intake_min = (self.slots / 4).max(1);
        let intake_held = intake_min.min(state.intake_inflight + state.intake_queue.len());
        // With no intake work the read-ahead cap keeps one slot; with intake
        // work it may drop to zero (slots = 1), so the two never exceed the
        // slots between them.
        let readahead_cap = if intake_held == 0 {
            cap
        } else {
            cap.saturating_sub(intake_held)
        };
        while state.readahead_inflight + state.background_inflight < readahead_cap
            && state.readahead_inflight + state.background_inflight + state.intake_inflight < cap
        {
            let Some(entry) = state.queue.pop_front() else {
                break;
            };
            entry.phase.store(ADMITTED, Ordering::SeqCst);
            state.readahead_inflight += 1;
            entry.wake.notify_one();
        }
        // Intake: its guaranteed share regardless of read-ahead, then any
        // idle slot outside the urgent reserve once read-ahead has drained.
        let bg_cap = self.slots.saturating_sub(self.reserve).max(1);
        // The total in flight stays under the slots either way: the
        // guaranteed share under `cap` (like read-ahead, it may use the
        // reserve only while no urgent request is in flight), the idle-slot
        // branch under `bg_cap`, so intake never exceeds the slots or takes
        // the urgent reserve from an urgent request.
        while !state.intake_queue.is_empty() && {
            let total = state.urgent_inflight
                + state.readahead_inflight
                + state.intake_inflight
                + state.background_inflight;
            (state.intake_inflight < intake_min && total < cap)
                || (state.queue.is_empty() && total < bg_cap)
        } {
            let Some(entry) = state.intake_queue.pop_front() else {
                break;
            };
            entry.phase.store(IN_ADMITTED, Ordering::SeqCst);
            state.intake_inflight += 1;
            entry.wake.notify_one();
        }
        // Background never runs while read-ahead or intake waits, and never
        // takes the urgent reserve, whether or not an urgent request is in
        // flight.
        while state.queue.is_empty()
            && state.intake_queue.is_empty()
            && state.urgent_inflight
                + state.readahead_inflight
                + state.intake_inflight
                + state.background_inflight
                < bg_cap
        {
            let Some(entry) = state.bg_queue.pop_front() else {
                break;
            };
            entry.phase.store(BG_ADMITTED, Ordering::SeqCst);
            state.background_inflight += 1;
            entry.wake.notify_one();
        }
    }
}

/// Releases a leader's place on drop: finished, failed or cancelled.
struct Leader {
    shared: Arc<Shared>,
    id: MessageId,
    flight: Arc<Flight>,
}

impl Drop for Leader {
    fn drop(&mut self) {
        let mut state = self.shared.lock();
        match self.flight.entry.phase.load(Ordering::SeqCst) {
            QUEUED => {
                let seq = self.flight.entry.seq;
                state.queue.retain(|entry| entry.seq != seq);
                self.shared.cancellations.fetch_add(1, Ordering::Relaxed);
                crate::telemetry::global().priority_cancellation();
            }
            BG_QUEUED => {
                let seq = self.flight.entry.seq;
                state.bg_queue.retain(|entry| entry.seq != seq);
                self.shared.cancellations.fetch_add(1, Ordering::Relaxed);
                crate::telemetry::global().priority_cancellation();
            }
            IN_QUEUED => {
                let seq = self.flight.entry.seq;
                state.intake_queue.retain(|entry| entry.seq != seq);
                self.shared.cancellations.fetch_add(1, Ordering::Relaxed);
                crate::telemetry::global().priority_cancellation();
            }
            ADMITTED => state.readahead_inflight -= 1,
            IN_ADMITTED => state.intake_inflight -= 1,
            BG_ADMITTED => state.background_inflight -= 1,
            _ => state.urgent_inflight -= 1,
        }
        if state
            .flights
            .get(&self.id)
            .is_some_and(|flight| Arc::ptr_eq(flight, &self.flight))
        {
            state.flights.remove(&self.id);
        }
        self.shared.pump(&mut state);
    }
}

/// WI-4678: hedged fetch settings. An urgent fetch that has waited longer than
/// `multiplier` times the typical article latency gets a second fetch of the
/// same article; the first answer wins. Hedges are limited to `cap` of all
/// fetches by a token bucket.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct HedgeConfig {
    /// Wait threshold as a multiple of the rolling median latency; `0` off.
    pub multiplier: f64,
    /// Hedges per fetch, as a fraction (`0.05` is 5%).
    pub cap: f64,
}

impl Default for HedgeConfig {
    fn default() -> Self {
        HedgeConfig {
            multiplier: 2.0,
            cap: 0.05,
        }
    }
}

/// Latency samples kept for the median.
const HEDGE_SAMPLES: usize = 256;
/// Fewest samples before hedging starts.
const HEDGE_MIN_SAMPLES: usize = 8;
/// Shortest wait before a hedge, so a fast source is never hedged.
const HEDGE_FLOOR: Duration = Duration::from_millis(100);
/// Largest burst of hedges the bucket saves up.
const HEDGE_BURST: f64 = 8.0;

#[derive(Default)]
struct HedgeState {
    recent: VecDeque<Duration>,
    tokens: f64,
}

struct Hedger {
    config: HedgeConfig,
    state: Mutex<HedgeState>,
}

impl Hedger {
    fn lock(&self) -> MutexGuard<'_, HedgeState> {
        self.state.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// A network fetch finished: feed the median and the token bucket.
    fn record(&self, elapsed: Duration) {
        let mut state = self.lock();
        state.tokens = (state.tokens + self.config.cap).min(HEDGE_BURST);
        if elapsed < Duration::from_millis(20) {
            return; // a cache hit, not a round trip
        }
        if state.recent.len() == HEDGE_SAMPLES {
            state.recent.pop_front();
        }
        state.recent.push_back(elapsed);
    }

    /// How long a read waits before it hedges; `None` while off or unsampled.
    fn threshold(&self) -> Option<Duration> {
        if self.config.multiplier <= 0.0 || self.config.cap <= 0.0 {
            return None;
        }
        let state = self.lock();
        if state.recent.len() < HEDGE_MIN_SAMPLES {
            return None;
        }
        let mut sorted: Vec<Duration> = state.recent.iter().copied().collect();
        drop(state);
        sorted.sort_unstable();
        let median = sorted[sorted.len() / 2];
        Some(median.mul_f64(self.config.multiplier).max(HEDGE_FLOOR))
    }

    fn take_token(&self) -> bool {
        let mut state = self.lock();
        if state.tokens >= 1.0 {
            state.tokens -= 1.0;
            true
        } else {
            false
        }
    }
}

/// An [`ArticleSource`] that serves urgent requests before read-ahead.
pub struct PriorityArticleSource<S> {
    inner: S,
    shared: Arc<Shared>,
    hedger: Hedger,
}

impl<S> PriorityArticleSource<S> {
    /// `slots` is how many requests the client works on at once (connections,
    /// times the pipeline depth for a pipelining client). The urgent reserve
    /// is 10% of it, at least 2.
    pub fn new(inner: S, slots: usize) -> Self {
        let slots = slots.max(1);
        Self::with_reserve(inner, slots, (slots / 10).max(2))
    }

    pub fn with_reserve(inner: S, slots: usize, reserve: usize) -> Self {
        let source = Self::build(inner, slots, reserve);
        let shared = source.shared.clone();
        crate::telemetry::global().register_priority(Arc::new(move || shared.snapshot()));
        source
    }

    fn build(inner: S, slots: usize, reserve: usize) -> Self {
        PriorityArticleSource {
            inner,
            hedger: Hedger {
                config: HedgeConfig::default(),
                state: Mutex::new(HedgeState::default()),
            },
            shared: Arc::new(Shared {
                slots: slots.max(1),
                reserve,
                state: Mutex::new(State::default()),
                promotions: AtomicU64::new(0),
                cancellations: AtomicU64::new(0),
                readahead_dispatched: AtomicU64::new(0),
                urgent_dispatched: AtomicU64::new(0),
                background_dispatched: AtomicU64::new(0),
                intake_dispatched: AtomicU64::new(0),
            }),
        }
    }

    /// WI-4678: set the hedged-fetch multiplier and cap.
    pub fn with_hedge(mut self, config: HedgeConfig) -> Self {
        self.hedger.config = config;
        self
    }

    pub fn inner(&self) -> &S {
        &self.inner
    }

    /// The slots, urgent reserve and intake minimum this wrapper runs with.
    pub fn limits(&self) -> (usize, usize, usize) {
        (
            self.shared.slots,
            self.shared.reserve,
            (self.shared.slots / 4).max(1),
        )
    }

    /// WI-4526: admitted and queued counts per class and the limits now.
    pub fn snapshot(&self) -> crate::telemetry::PrioritySnapshot {
        self.shared.snapshot()
    }

    pub fn stats(&self) -> PriorityStats {
        PriorityStats {
            promotions: self.shared.promotions.load(Ordering::Relaxed),
            cancellations: self.shared.cancellations.load(Ordering::Relaxed),
            readahead_dispatched: self.shared.readahead_dispatched.load(Ordering::Relaxed),
            urgent_dispatched: self.shared.urgent_dispatched.load(Ordering::Relaxed),
            background_dispatched: self.shared.background_dispatched.load(Ordering::Relaxed),
            intake_dispatched: self.shared.intake_dispatched.load(Ordering::Relaxed),
        }
    }
}

enum Role {
    Follow(watch::Receiver<Option<Result<Decoded, ArticleError>>>),
    Lead(Leader),
}

impl<S: ArticleSource> PriorityArticleSource<S> {
    fn join(&self, id: &MessageId, class: FetchClass) -> Role {
        let shared = &self.shared;
        let mut state = shared.lock();
        if let Some(flight) = state.flights.get(id).cloned() {
            if class == FetchClass::Urgent
                && [QUEUED, BG_QUEUED, IN_QUEUED].into_iter().any(|from| {
                    flight
                        .entry
                        .phase
                        .compare_exchange(from, PROMOTED, Ordering::SeqCst, Ordering::SeqCst)
                        .is_ok()
                })
            {
                let seq = flight.entry.seq;
                state.queue.retain(|entry| entry.seq != seq);
                state.bg_queue.retain(|entry| entry.seq != seq);
                state.intake_queue.retain(|entry| entry.seq != seq);
                state.urgent_inflight += 1;
                shared.promotions.fetch_add(1, Ordering::Relaxed);
                crate::telemetry::global().priority_promotion();
                flight.entry.wake.notify_one();
            }
            return Role::Follow(flight.result.subscribe());
        }
        let seq = state.next_seq;
        state.next_seq += 1;
        let phase = match class {
            FetchClass::Urgent => DIRECT,
            FetchClass::Readahead => QUEUED,
            FetchClass::Background => BG_QUEUED,
            FetchClass::Intake => IN_QUEUED,
        };
        let entry = Arc::new(Entry {
            seq,
            phase: AtomicU8::new(phase),
            wake: Notify::new(),
        });
        let (result, _) = watch::channel(None);
        let flight = Arc::new(Flight {
            entry: entry.clone(),
            result,
        });
        state.flights.insert(id.clone(), flight.clone());
        match class {
            FetchClass::Urgent => state.urgent_inflight += 1,
            FetchClass::Readahead => {
                state.queue.push_back(entry);
                shared.pump(&mut state);
            }
            FetchClass::Background => {
                state.bg_queue.push_back(entry);
                shared.pump(&mut state);
            }
            FetchClass::Intake => {
                state.intake_queue.push_back(entry);
                shared.pump(&mut state);
            }
        }
        Role::Lead(Leader {
            shared: shared.clone(),
            id: id.clone(),
            flight,
        })
    }

    /// A slot-accounted place for a request that is not a shared fetch (a
    /// STAT): it takes a queue position and slot like a body fetch but is
    /// never coalesced with another request for the same id.
    fn solo(&self, id: &MessageId, class: FetchClass) -> Leader {
        let shared = &self.shared;
        let mut state = shared.lock();
        let seq = state.next_seq;
        state.next_seq += 1;
        let phase = match class {
            FetchClass::Urgent => DIRECT,
            FetchClass::Readahead => QUEUED,
            FetchClass::Background => BG_QUEUED,
            FetchClass::Intake => IN_QUEUED,
        };
        let entry = Arc::new(Entry {
            seq,
            phase: AtomicU8::new(phase),
            wake: Notify::new(),
        });
        let (result, _) = watch::channel(None);
        let flight = Arc::new(Flight {
            entry: entry.clone(),
            result,
        });
        match class {
            FetchClass::Urgent => state.urgent_inflight += 1,
            FetchClass::Readahead => {
                state.queue.push_back(entry);
                shared.pump(&mut state);
            }
            FetchClass::Background => {
                state.bg_queue.push_back(entry);
                shared.pump(&mut state);
            }
            FetchClass::Intake => {
                state.intake_queue.push_back(entry);
                shared.pump(&mut state);
            }
        }
        Leader {
            shared: shared.clone(),
            id: id.clone(),
            flight,
        }
    }

    fn counter_for(&self, phase: u8) -> &AtomicU64 {
        match phase {
            ADMITTED => &self.shared.readahead_dispatched,
            BG_ADMITTED => &self.shared.background_dispatched,
            IN_ADMITTED => &self.shared.intake_dispatched,
            _ => &self.shared.urgent_dispatched,
        }
    }

    async fn lead(
        &self,
        leader: Leader,
        id: &MessageId,
        hint: SizeHint,
    ) -> Result<Decoded, ArticleError> {
        let queued_at = Instant::now();
        let entry = leader.flight.entry.clone();
        let mut trace = TraceGuard::start(current_class());
        // A queued read-ahead waits here until a slot frees or a reader
        // promotes it. Dropping the future in this loop is a cancellation.
        let live = LIVE.try_with(Arc::clone).ok();
        while queued(entry.phase.load(Ordering::SeqCst)) {
            match &live {
                None => entry.wake.notified().await,
                Some(live) => tokio::select! {
                    () = entry.wake.notified() => {}
                    () = tokio::time::sleep(RECLASS_EVERY) => self.shared.requeue(&entry, live()),
                },
            }
        }
        trace.admit();
        let phase = entry.phase.load(Ordering::SeqCst);
        let urgent = !admitted_non_urgent(phase);
        crate::telemetry::global().queue_wait(urgent, queued_at.elapsed());
        let counter = self.counter_for(phase);
        counter.fetch_add(1, Ordering::Relaxed);
        let started = tokio::time::Instant::now();
        // WI-5520: a promoted entry runs on its read-ahead task, but a reader
        // now waits on it, so it asks the connection budget as urgent.
        let result = if phase == PROMOTED {
            with_class(FetchClass::Urgent, self.inner.fetch(id, hint)).await
        } else {
            self.inner.fetch(id, hint).await
        };
        if result.is_ok() {
            self.hedger.record(started.elapsed());
        }
        leader.flight.result.send_replace(Some(result.clone()));
        result
    }
}

impl<S: ArticleSource> PriorityArticleSource<S> {
    /// WI-4678: an urgent fetch (a reader waits on it) that outlasts the hedge
    /// threshold gets a second fetch straight to the client, outside the
    /// single-flight map, and the first good answer wins. The loser is
    /// dropped. If the hedge wins, the original's flight is dropped, so
    /// followers of it fetch again.
    async fn fetch_hedged(&self, id: &MessageId, hint: SizeHint) -> Result<Decoded, ArticleError> {
        let Some(threshold) = self.hedger.threshold() else {
            return self.fetch_shared(id, hint).await;
        };
        let mut primary = std::pin::pin!(self.fetch_shared(id, hint));
        tokio::select! {
            result = &mut primary => return result,
            () = tokio::time::sleep(threshold) => {}
        }
        let telemetry = crate::telemetry::global();
        if !self.hedger.take_token() {
            telemetry.hedge_capped();
            return primary.await;
        }
        telemetry.hedge_issued();
        let mut hedge = std::pin::pin!(self.inner.fetch(id, hint));
        tokio::select! {
            result = &mut primary => match result {
                Ok(decoded) => Ok(decoded),
                Err(_) => hedge.await.inspect(|_| telemetry.hedge_won()),
            },
            result = &mut hedge => match result {
                Ok(decoded) => {
                    telemetry.hedge_won();
                    Ok(decoded)
                }
                Err(_) => primary.await,
            },
        }
    }

    async fn fetch_shared(&self, id: &MessageId, hint: SizeHint) -> Result<Decoded, ArticleError> {
        let class = current_class();
        loop {
            match self.join(id, class) {
                Role::Lead(leader) => return self.lead(leader, id, hint).await,
                Role::Follow(mut rx) => loop {
                    if let Some(result) = rx.borrow().clone() {
                        return result;
                    }
                    if rx.changed().await.is_err() {
                        // The leader went away unfinished (its stream sought):
                        // take the article over, or follow its successor.
                        if let Some(result) = rx.borrow().clone() {
                            return result;
                        }
                        break;
                    }
                },
            }
        }
    }
}

impl<S: ArticleSource> ArticleSource for PriorityArticleSource<S> {
    async fn fetch(&self, id: &MessageId, hint: SizeHint) -> Result<Decoded, ArticleError> {
        if current_class() == FetchClass::Urgent {
            self.fetch_hedged(id, hint).await
        } else {
            self.fetch_shared(id, hint).await
        }
    }

    async fn exists(&self, id: &MessageId) -> Presence {
        // A STAT takes a slot like a body fetch, so intake's Readahead STATs
        // yield to urgent reads and respect the reserve.
        let leader = self.solo(id, current_class());
        let entry = leader.flight.entry.clone();
        let mut trace = TraceGuard::start(current_class());
        while queued(entry.phase.load(Ordering::SeqCst)) {
            entry.wake.notified().await;
        }
        trace.admit();
        let counter = self.counter_for(entry.phase.load(Ordering::SeqCst));
        counter.fetch_add(1, Ordering::Relaxed);
        let presence = self.inner.exists(id).await;
        drop(leader);
        presence
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::AtomicUsize;
    use std::time::Duration;
    use tokio::sync::Semaphore;

    const ARTICLE: Duration = Duration::from_millis(100);

    /// A client with `connections` connections, first in first out, each
    /// article taking `ARTICLE`. Records fetches and each id's wait for a
    /// connection.
    struct Fake {
        connections: Semaphore,
        fetched: Mutex<Vec<String>>,
        waits: Mutex<HashMap<String, Duration>>,
        active: AtomicUsize,
    }

    impl Fake {
        fn new(connections: usize) -> Self {
            Fake {
                connections: Semaphore::new(connections),
                fetched: Mutex::new(Vec::new()),
                waits: Mutex::new(HashMap::new()),
                active: AtomicUsize::new(0),
            }
        }

        fn count(&self, name: &str) -> usize {
            let key = id(name).as_str().to_string();
            self.fetched
                .lock()
                .unwrap()
                .iter()
                .filter(|f| **f == key)
                .count()
        }
    }

    impl ArticleSource for Fake {
        async fn fetch(&self, id: &MessageId, _hint: SizeHint) -> Result<Decoded, ArticleError> {
            let asked = tokio::time::Instant::now();
            let _permit = self.connections.acquire().await.unwrap();
            self.waits
                .lock()
                .unwrap()
                .insert(id.as_str().to_string(), asked.elapsed());
            self.fetched.lock().unwrap().push(id.as_str().to_string());
            self.active.fetch_add(1, Ordering::SeqCst);
            tokio::time::sleep(ARTICLE).await;
            self.active.fetch_sub(1, Ordering::SeqCst);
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

    fn id(name: &str) -> MessageId {
        MessageId::parse(&format!("{name}@test")).unwrap()
    }

    fn readahead(
        source: &Arc<PriorityArticleSource<Fake>>,
        name: &str,
    ) -> tokio::task::JoinHandle<Result<Decoded, ArticleError>> {
        let source = source.clone();
        let id = id(name);
        tokio::spawn(async move {
            with_class(FetchClass::Readahead, async {
                source.fetch(&id, SizeHint::default()).await
            })
            .await
        })
    }

    #[tokio::test(start_paused = true)]
    async fn an_urgent_request_waits_at_most_one_article_behind_saturated_readahead() {
        const CONNECTIONS: usize = 10;
        let source = Arc::new(PriorityArticleSource::new(
            Fake::new(CONNECTIONS),
            CONNECTIONS,
        ));
        // Twelve streams, each queueing far more read-ahead than the client
        // can run.
        let mut tasks = Vec::new();
        for stream in 0..12 {
            for n in 0..20 {
                tasks.push(readahead(&source, &format!("s{stream}-{n}")));
            }
        }
        tokio::time::sleep(ARTICLE / 2).await;
        for n in 0..5 {
            source
                .fetch(&id(&format!("urgent{n}")), SizeHint::default())
                .await
                .unwrap();
            tokio::time::sleep(ARTICLE / 3).await;
        }
        for n in 0..5 {
            let key = id(&format!("urgent{n}")).as_str().to_string();
            let wait = source.inner().waits.lock().unwrap()[&key];
            assert!(wait <= ARTICLE, "urgent{n} waited {wait:?}");
        }
        for task in tasks {
            task.await.unwrap().unwrap();
        }
        let stats = source.stats();
        assert_eq!(stats.urgent_dispatched, 5);
        assert_eq!(stats.readahead_dispatched, 240);
    }

    #[tokio::test(start_paused = true)]
    async fn readahead_uses_every_slot_when_nothing_is_urgent() {
        let source = Arc::new(PriorityArticleSource::new(Fake::new(10), 10));
        let tasks: Vec<_> = (0..30)
            .map(|n| readahead(&source, &format!("r{n}")))
            .collect();
        tokio::time::sleep(ARTICLE / 2).await;
        assert_eq!(source.inner().active.load(Ordering::SeqCst), 10);
        for task in tasks {
            task.await.unwrap().unwrap();
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_waiting_reader_promotes_queued_readahead_without_a_second_fetch() {
        let source = Arc::new(PriorityArticleSource::new(Fake::new(4), 4));
        let tasks: Vec<_> = (0..12)
            .map(|n| readahead(&source, &format!("r{n}")))
            .collect();
        tokio::time::sleep(ARTICLE / 2).await;
        // r11 is still queued; the reader wants it now.
        assert_eq!(source.inner().count("r11"), 0);
        source.fetch(&id("r11"), SizeHint::default()).await.unwrap();
        for task in tasks {
            task.await.unwrap().unwrap();
        }
        assert_eq!(source.inner().count("r11"), 1);
        assert_eq!(source.stats().promotions, 1);
        // Every article was fetched exactly once.
        assert_eq!(source.inner().fetched.lock().unwrap().len(), 12);
    }

    #[tokio::test(start_paused = true)]
    async fn cancelled_readahead_is_never_fetched() {
        let source = Arc::new(PriorityArticleSource::new(Fake::new(4), 4));
        let tasks: Vec<_> = (0..10)
            .map(|n| readahead(&source, &format!("r{n}")))
            .collect();
        tokio::time::sleep(ARTICLE / 2).await;
        // r0..r3 are on the wire; the stream seeks and drops the rest.
        for task in &tasks[4..] {
            task.abort();
        }
        for task in tasks.into_iter().take(4) {
            task.await.unwrap().unwrap();
        }
        tokio::time::sleep(ARTICLE * 5).await;
        let fetched = source.inner().fetched.lock().unwrap().clone();
        assert_eq!(fetched.len(), 4, "{fetched:?}");
        assert_eq!(source.stats().cancellations, 6);
    }

    #[tokio::test(start_paused = true)]
    async fn a_reader_whose_leader_was_cancelled_takes_the_article_over() {
        let source = Arc::new(PriorityArticleSource::new(Fake::new(2), 2));
        let tasks: Vec<_> = (0..6)
            .map(|n| readahead(&source, &format!("r{n}")))
            .collect();
        tokio::time::sleep(ARTICLE / 2).await;
        let reader = {
            let source = source.clone();
            tokio::spawn(async move { source.fetch(&id("r5"), SizeHint::default()).await })
        };
        tokio::task::yield_now().await;
        tasks[5].abort();
        reader.await.unwrap().unwrap();
        assert_eq!(source.inner().count("r5"), 1);
    }

    /// A source whose STAT holds a connection like a fetch.
    struct Stat {
        connections: Semaphore,
        order: Mutex<Vec<String>>,
        active: AtomicUsize,
        peak: AtomicUsize,
    }

    impl ArticleSource for Stat {
        async fn fetch(&self, id: &MessageId, _hint: SizeHint) -> Result<Decoded, ArticleError> {
            let _permit = self.connections.acquire().await.unwrap();
            self.order.lock().unwrap().push(id.as_str().to_string());
            tokio::time::sleep(ARTICLE).await;
            Ok(Decoded {
                begin: 0,
                end: 1,
                data: bytes::Bytes::from_static(b"x"),
                crc_ok: Some(true),
                meta: Default::default(),
            })
        }

        async fn exists(&self, id: &MessageId) -> Presence {
            let _permit = self.connections.acquire().await.unwrap();
            self.order.lock().unwrap().push(id.as_str().to_string());
            let now = self.active.fetch_add(1, Ordering::SeqCst) + 1;
            self.peak.fetch_max(now, Ordering::SeqCst);
            tokio::time::sleep(ARTICLE).await;
            self.active.fetch_sub(1, Ordering::SeqCst);
            Presence::Present
        }
    }

    #[tokio::test(start_paused = true)]
    async fn intake_stats_yield_to_an_urgent_fetch_and_keep_its_reserve() {
        const SLOTS: usize = 4;
        const RESERVE: usize = 2;
        let source = Arc::new(PriorityArticleSource::with_reserve(
            Stat {
                connections: Semaphore::new(SLOTS),
                order: Mutex::new(Vec::new()),
                active: AtomicUsize::new(0),
                peak: AtomicUsize::new(0),
            },
            SLOTS,
            RESERVE,
        ));
        // Intake STATs far beyond the pool, at the read-ahead class.
        let stats: Vec<_> = (0..40)
            .map(|n| {
                let source = source.clone();
                tokio::spawn(async move {
                    with_class(FetchClass::Readahead, async {
                        source.exists(&id(&format!("stat{n}"))).await
                    })
                    .await
                })
            })
            .collect();
        tokio::time::sleep(ARTICLE / 2).await;
        // All slots are busy with STATs; the STATs queued behind them wait.
        assert_eq!(source.inner().active.load(Ordering::SeqCst), SLOTS);
        let urgent = source.fetch(&id("urgent"), SizeHint::default()).await;
        assert!(urgent.is_ok());
        let order = source.inner().order.lock().unwrap().clone();
        let position = order.iter().position(|n| n.contains("urgent")).unwrap();
        // Only the STATs already with the client, plus those the cap admits
        // while the urgent request is in flight (slots minus the reserve),
        // can precede it; the other STATs queue behind it.
        assert!(
            position <= SLOTS + (SLOTS - RESERVE),
            "urgent served at position {position}"
        );
        for task in stats {
            assert!(matches!(task.await.unwrap(), Presence::Present));
        }
        assert_eq!(source.stats().readahead_dispatched, 40);
        assert_eq!(source.stats().urgent_dispatched, 1);
    }

    fn background(
        source: &Arc<PriorityArticleSource<Stat>>,
        name: &str,
    ) -> tokio::task::JoinHandle<Presence> {
        let source = source.clone();
        let id = id(name);
        tokio::spawn(async move {
            with_class(FetchClass::Background, async { source.exists(&id).await }).await
        })
    }

    fn stat_source(slots: usize, reserve: usize) -> Arc<PriorityArticleSource<Stat>> {
        Arc::new(PriorityArticleSource::with_reserve(
            Stat {
                connections: Semaphore::new(slots),
                order: Mutex::new(Vec::new()),
                active: AtomicUsize::new(0),
                peak: AtomicUsize::new(0),
            },
            slots,
            reserve,
        ))
    }

    /// A client with far more connections than the wrapper's `slots`, so any
    /// over-admission shows in `peak` instead of queueing at the client.
    fn wide_stat_source(slots: usize, reserve: usize) -> Arc<PriorityArticleSource<Stat>> {
        Arc::new(PriorityArticleSource::with_reserve(
            Stat {
                connections: Semaphore::new(1000),
                order: Mutex::new(Vec::new()),
                active: AtomicUsize::new(0),
                peak: AtomicUsize::new(0),
            },
            slots,
            reserve,
        ))
    }

    fn stat_tasks(
        source: &Arc<PriorityArticleSource<Stat>>,
        class: FetchClass,
        prefix: &str,
        count: usize,
    ) -> Vec<tokio::task::JoinHandle<Presence>> {
        (0..count)
            .map(|n| {
                let source = source.clone();
                let id = id(&format!("{prefix}{n}"));
                tokio::spawn(
                    async move { with_class(class, async { source.exists(&id).await }).await },
                )
            })
            .collect()
    }

    #[tokio::test(start_paused = true)]
    async fn readahead_gets_every_unreserved_slot_when_no_intake_is_queued() {
        let source = wide_stat_source(10, 2);
        let urgent = {
            let source = source.clone();
            tokio::spawn(async move { source.exists(&id("u")).await })
        };
        let ra = stat_tasks(&source, FetchClass::Readahead, "r", 40);
        tokio::time::sleep(ARTICLE / 2).await;
        // One urgent in flight: read-ahead is capped at slots - reserve
        // (10 - 2 = 8), with no intake holding any back.
        let active = source.inner().active.load(Ordering::SeqCst);
        assert_eq!(active, 8 + 1, "8 read-ahead + the urgent one");
        urgent.await.unwrap();
        for task in ra {
            task.await.unwrap();
        }
    }

    #[tokio::test(start_paused = true)]
    async fn intake_alone_never_exceeds_the_cap_or_the_urgent_reserve() {
        let source = wide_stat_source(10, 2);
        let intake = stat_tasks(&source, FetchClass::Intake, "i", 60);
        for task in intake {
            task.await.unwrap();
        }
        let peak = source.inner().peak.load(Ordering::SeqCst);
        assert!(peak <= 8, "intake peaked at {peak}, cap is 8");
    }

    #[tokio::test(start_paused = true)]
    async fn intake_with_readahead_never_exceeds_the_cap_or_the_urgent_reserve() {
        let source = wide_stat_source(10, 2);
        let ra = stat_tasks(&source, FetchClass::Readahead, "r", 60);
        tokio::task::yield_now().await;
        let intake = stat_tasks(&source, FetchClass::Intake, "i", 60);
        for task in intake.into_iter().chain(ra) {
            task.await.unwrap();
        }
        let peak = source.inner().peak.load(Ordering::SeqCst);
        assert!(peak <= 10, "peaked at {peak}, slots are 10");
    }

    #[tokio::test(start_paused = true)]
    async fn one_slot_never_runs_two() {
        let source = wide_stat_source(1, 2);
        let ra = stat_tasks(&source, FetchClass::Readahead, "r", 10);
        tokio::task::yield_now().await;
        let intake = stat_tasks(&source, FetchClass::Intake, "i", 10);
        for task in intake.into_iter().chain(ra) {
            task.await.unwrap();
        }
        assert_eq!(source.inner().peak.load(Ordering::SeqCst), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn background_fills_idle_slots_outside_the_reserve_when_nothing_else_waits() {
        let source = stat_source(10, 2);
        let tasks: Vec<_> = (0..30)
            .map(|n| background(&source, &format!("b{n}")))
            .collect();
        tokio::time::sleep(ARTICLE / 2).await;
        // Slots minus the urgent reserve, and the rest queue.
        assert_eq!(source.inner().active.load(Ordering::SeqCst), 8);
        for task in tasks {
            assert!(matches!(task.await.unwrap(), Presence::Present));
        }
        assert_eq!(source.stats().background_dispatched, 30);
    }

    #[tokio::test(start_paused = true)]
    async fn background_never_runs_while_readahead_is_queued() {
        let source = stat_source(4, 1);
        let bg: Vec<_> = (0..6)
            .map(|n| background(&source, &format!("b{n}")))
            .collect();
        tokio::task::yield_now().await;
        // Read-ahead arrives after background and queues behind a full pool.
        let ra: Vec<_> = (0..9)
            .map(|n| {
                let source = source.clone();
                tokio::spawn(async move {
                    with_class(FetchClass::Readahead, async {
                        source.exists(&id(&format!("r{n}"))).await
                    })
                    .await
                })
            })
            .collect();
        for task in ra.into_iter().chain(bg) {
            task.await.unwrap();
        }
        let order = source.inner().order.lock().unwrap().clone();
        let last_readahead = order
            .iter()
            .rposition(|n| n.trim_start_matches('<').starts_with('r'))
            .unwrap();
        // Background STATs that started after read-ahead first queued may
        // only start once the read-ahead queue has drained.
        let first_queued_readahead = order
            .iter()
            .position(|n| n.trim_start_matches('<').starts_with('r'))
            .unwrap();
        for (position, name) in order.iter().enumerate() {
            if name.trim_start_matches('<').starts_with('b') && position > first_queued_readahead {
                assert!(
                    position > last_readahead,
                    "{name} ran at {position} before the last read-ahead at {last_readahead}: {order:?}"
                );
            }
        }
    }

    #[tokio::test(start_paused = true)]
    async fn intake_progresses_while_readahead_is_continuously_queued() {
        const SLOTS: usize = 8;
        let source = stat_source(SLOTS, 2);
        // Far more read-ahead than the pool can drain, queued first.
        let ra: Vec<_> = (0..80)
            .map(|n| {
                let source = source.clone();
                tokio::spawn(async move {
                    with_class(FetchClass::Readahead, async {
                        source.exists(&id(&format!("r{n}"))).await
                    })
                    .await
                })
            })
            .collect();
        tokio::task::yield_now().await;
        let intake: Vec<_> = (0..6)
            .map(|n| {
                let source = source.clone();
                tokio::spawn(async move {
                    with_class(FetchClass::Intake, async {
                        source.exists(&id(&format!("i{n}"))).await
                    })
                    .await
                })
            })
            .collect();
        for task in intake {
            assert!(matches!(task.await.unwrap(), Presence::Present));
        }
        // Every intake STAT finished while read-ahead was still queued.
        let order = source.inner().order.lock().unwrap().clone();
        let readahead_started = order
            .iter()
            .filter(|n| n.trim_start_matches('<').starts_with('r'))
            .count();
        assert!(
            readahead_started < 80,
            "intake only ran after read-ahead drained: {order:?}"
        );
        for task in ra {
            task.await.unwrap();
        }
        assert_eq!(source.stats().intake_dispatched, 6);
    }

    #[tokio::test(start_paused = true)]
    async fn intake_runs_before_background_in_idle_slots() {
        let source = stat_source(4, 1);
        let bg: Vec<_> = (0..12)
            .map(|n| background(&source, &format!("b{n}")))
            .collect();
        tokio::task::yield_now().await;
        let intake: Vec<_> = (0..6)
            .map(|n| {
                let source = source.clone();
                tokio::spawn(async move {
                    with_class(FetchClass::Intake, async {
                        source.exists(&id(&format!("i{n}"))).await
                    })
                    .await
                })
            })
            .collect();
        for task in intake.into_iter().chain(bg) {
            task.await.unwrap();
        }
        let order = source.inner().order.lock().unwrap().clone();
        let last_intake = order
            .iter()
            .rposition(|n| n.trim_start_matches('<').starts_with('i'))
            .unwrap();
        let first_queued_bg = order
            .iter()
            .position(|n| n.trim_start_matches('<').starts_with('b'))
            .unwrap();
        // Background that began after intake queued waits for intake to drain.
        for (position, name) in order.iter().enumerate() {
            if name.trim_start_matches('<').starts_with('b') && position > first_queued_bg + 3 {
                assert!(
                    position > last_intake,
                    "{name} before intake drained: {order:?}"
                );
            }
        }
    }

    #[tokio::test(start_paused = true)]
    async fn urgent_beats_background_and_readahead() {
        const SLOTS: usize = 4;
        let source = stat_source(SLOTS, 2);
        let mut tasks: Vec<_> = (0..20)
            .map(|n| background(&source, &format!("b{n}")))
            .collect();
        for n in 0..20 {
            let source = source.clone();
            tasks.push(tokio::spawn(async move {
                with_class(FetchClass::Readahead, async {
                    source.exists(&id(&format!("r{n}"))).await
                })
                .await
            }));
        }
        tokio::time::sleep(ARTICLE / 2).await;
        source
            .fetch(&id("urgent"), SizeHint::default())
            .await
            .unwrap();
        let order = source.inner().order.lock().unwrap().clone();
        let position = order.iter().position(|n| n.contains("urgent")).unwrap();
        // Only what was already with the client, plus what the cap admitted
        // beside the urgent request, can precede it.
        assert!(position <= SLOTS + 2, "urgent at {position}: {order:?}");
        for task in tasks {
            task.await.unwrap();
        }
        assert_eq!(source.stats().urgent_dispatched, 1);
    }
    #[tokio::test(start_paused = true)]
    async fn snapshot_reports_inflight_queued_and_limits_per_class() {
        let source = Arc::new(PriorityArticleSource::with_reserve(Fake::new(4), 4, 1));
        assert_eq!(source.limits(), (4, 1, 1));
        let idle = source.snapshot();
        assert_eq!((idle.slots, idle.reserve, idle.intake_min), (4, 1, 1));
        assert_eq!(idle.cap, 4);
        assert_eq!(idle.inflight, [0; 4]);
        // Six read-ahead fetches on four slots: four admitted, two queued.
        let tasks: Vec<_> = (0..6)
            .map(|n| readahead(&source, &format!("g{n}")))
            .collect();
        tokio::time::sleep(ARTICLE / 2).await;
        let busy = source.snapshot();
        assert_eq!(busy.inflight[1], 4);
        assert_eq!(busy.queued[1], 2);
        assert_eq!(busy.queued[0], 0);
        for task in tasks {
            task.await.unwrap().unwrap();
        }
        assert_eq!(source.snapshot().inflight, [0; 4]);
        assert_eq!(source.snapshot().queued, [0; 4]);
    }

    #[tokio::test(start_paused = true)]
    async fn a_read_trace_names_the_class_and_the_admission_wait() {
        let source = Arc::new(PriorityArticleSource::with_reserve(Fake::new(1), 1, 0));
        // One slot, held by read-ahead for ARTICLE, so the traced
        // read-ahead request queues about that long.
        let first = readahead(&source, "t0");
        tokio::time::sleep(Duration::from_millis(1)).await;
        let traced = {
            let source = source.clone();
            tokio::spawn(async move {
                with_trace(with_class(FetchClass::Readahead, async {
                    source.fetch(&id("t1"), SizeHint::default()).await
                }))
                .await
            })
        };
        first.await.unwrap().unwrap();
        let (fetched, summary) = traced.await.unwrap();
        fetched.unwrap();
        assert_eq!(summary.class_label(), "readahead");
        assert_eq!((summary.fetches, summary.unadmitted), (1, 0));
        assert!(summary.max_wait >= ARTICLE / 2, "{summary:?}");
        // An untraced task, and an urgent one, are labelled apart.
        let (fetched, urgent) = with_trace(source.fetch(&id("t2"), SizeHint::default())).await;
        fetched.unwrap();
        assert_eq!(urgent.class_label(), "urgent");
        let (_, none) = with_trace(async {}).await;
        assert_eq!(none.class_label(), "none");
    }

    #[tokio::test(start_paused = true)]
    async fn a_read_that_gives_up_while_queued_records_its_wait() {
        let source = Arc::new(PriorityArticleSource::with_reserve(Fake::new(1), 1, 0));
        let first = readahead(&source, "q0");
        tokio::time::sleep(Duration::from_millis(1)).await;
        let (queued, summary) = with_trace(with_class(
            FetchClass::Readahead,
            tokio::time::timeout(ARTICLE / 4, source.fetch(&id("q1"), SizeHint::default())),
        ))
        .await;
        assert!(queued.is_err());
        first.await.unwrap().unwrap();
        assert_eq!((summary.fetches, summary.unadmitted), (1, 1));
        assert!(
            summary.max_wait >= ARTICLE / 4 - Duration::from_millis(1),
            "{summary:?}"
        );
    }

    /// WI-4678: a source whose first fetch of some articles takes 10 s while
    /// everything else takes 1 s (a slow tail). A re-fetch of the same id is
    /// fast, as it is through a proxy that picks another backend.
    struct Tail {
        seen: Mutex<HashMap<String, usize>>,
        calls: AtomicUsize,
    }

    impl ArticleSource for Tail {
        async fn fetch(&self, id: &MessageId, _hint: SizeHint) -> Result<Decoded, ArticleError> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            let name = id.as_str().to_string();
            let attempt = {
                let mut seen = self.seen.lock().unwrap();
                let n = seen.entry(name.clone()).or_insert(0);
                *n += 1;
                *n
            };
            let n: usize = name
                .split('@')
                .next()
                .unwrap()
                .chars()
                .filter(char::is_ascii_digit)
                .collect::<String>()
                .parse()
                .unwrap();
            let slow = attempt == 1 && n >= 20 && n % 20 == 5;
            tokio::time::sleep(Duration::from_secs(if slow { 10 } else { 1 })).await;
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

    async fn run_tail(config: HedgeConfig) -> (Duration, usize, usize) {
        let source = PriorityArticleSource::new(
            Tail {
                seen: Mutex::new(HashMap::new()),
                calls: AtomicUsize::new(0),
            },
            4,
        )
        .with_hedge(config);
        let mut worst = Duration::ZERO;
        for n in 0..100 {
            let started = tokio::time::Instant::now();
            source
                .fetch(&id(&format!("a{n}")), SizeHint::default())
                .await
                .unwrap();
            worst = worst.max(started.elapsed());
        }
        (worst, source.inner().calls.load(Ordering::SeqCst), 100)
    }

    #[tokio::test(start_paused = true)]
    async fn a_hedge_cuts_the_slow_tail_within_the_cap() {
        let (worst, calls, fetches) = run_tail(HedgeConfig::default()).await;
        assert!(worst < Duration::from_secs(4), "worst read {worst:?}");
        let hedges = calls - fetches;
        assert!(hedges >= 1, "the slow tail was never hedged");
        assert!(hedges * 100 <= fetches * 5, "{hedges} hedges of {fetches}");
    }

    #[tokio::test(start_paused = true)]
    async fn without_hedging_the_slow_tail_stalls_the_read() {
        let off = HedgeConfig {
            multiplier: 0.0,
            ..HedgeConfig::default()
        };
        let (worst, calls, fetches) = run_tail(off).await;
        assert!(worst >= Duration::from_secs(10));
        assert_eq!(calls, fetches);
    }

    #[tokio::test(start_paused = true)]
    async fn the_cap_refuses_hedges_beyond_the_token_bucket() {
        let tight = HedgeConfig {
            multiplier: 2.0,
            cap: 0.001,
        };
        let (worst, calls, fetches) = run_tail(tight).await;
        assert_eq!(calls, fetches, "no token, so no hedge");
        assert!(worst >= Duration::from_secs(10));
    }

    /// WI-6419: a queued fetch whose stream is promoted goes ahead of the
    /// background fetches queued before it.
    #[tokio::test(start_paused = true)]
    async fn a_queued_fetch_follows_its_live_class() {
        let source = Arc::new(PriorityArticleSource::with_reserve(Fake::new(1), 1, 0));
        let fetch = |name: String, live: LiveClass| {
            let source = source.clone();
            tokio::spawn(with_live_class(live, async move {
                source.fetch(&id(&name), SizeHint::default()).await
            }))
        };
        let background: LiveClass = Arc::new(|| FetchClass::Background);
        let mut tasks: Vec<_> = (0..20)
            .map(|n| fetch(format!("scan{n}"), background.clone()))
            .collect();
        tokio::task::yield_now().await;
        let playing = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let flag = playing.clone();
        tasks.push(fetch(
            "film".into(),
            Arc::new(move || {
                if flag.load(Ordering::SeqCst) {
                    FetchClass::Readahead
                } else {
                    FetchClass::Background
                }
            }),
        ));
        tokio::task::yield_now().await;
        playing.store(true, Ordering::SeqCst);
        tokio::time::sleep(Duration::from_millis(500)).await;
        assert_eq!(
            source.inner().count("film"),
            1,
            "still behind the scan's queue"
        );
        for task in tasks {
            task.await.unwrap().unwrap();
        }
    }
}
