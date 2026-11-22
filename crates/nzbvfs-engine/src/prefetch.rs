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
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};

use tokio::sync::{Notify, OwnedSemaphorePermit, Semaphore};
use tokio::task::AbortHandle;

use crate::source::{ByteSource, MessageId, SizeHint};

/// A point-in-time view of the readahead budget, for `/metrics`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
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
}

#[derive(Default)]
struct Counters {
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
}

/// Default ceiling on a run's readahead window.
pub const DEFAULT_MAX_WINDOW: u64 = 64 * 1024 * 1024;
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
        }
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
        }
    }

    /// A new, empty lane for one stream.
    pub fn lane(&self) -> Lane {
        Lane {
            pool: self.clone(),
            state: Arc::new(Mutex::new(LaneState::default())),
        }
    }
}

#[derive(Default)]
struct LaneState {
    /// Planned fetches by article index; the lowest index, the one nearest
    /// the reader, starts first.
    jobs: BTreeMap<usize, (MessageId, SizeHint)>,
    /// A feeder task is running for this lane.
    feeding: bool,
    /// Fetches this lane has started and may still be running. A seek aborts
    /// them: their articles belong to the position the reader left.
    running: Vec<AbortHandle>,
}

/// One started background fetch. Dropping it, whether the fetch finished or
/// its task was aborted, returns the in-flight count and the budget permit.
struct Flight {
    counters: Arc<Counters>,
    _permit: OwnedSemaphorePermit,
}

impl Drop for Flight {
    fn drop(&mut self) {
        self.counters.in_flight.fetch_sub(1, Ordering::Relaxed);
    }
}

/// One stream's queue of planned fetches.
pub(crate) struct Lane {
    pool: PrefetchPool,
    state: Arc<Mutex<LaneState>>,
}

/// The lane state survives a panic elsewhere: it holds only a queue and a
/// flag, both valid after any partial update.
fn lock(state: &Mutex<LaneState>) -> MutexGuard<'_, LaneState> {
    state
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

impl Lane {
    /// Queue `job`, starting the lane's feeder on `runtime` if it is idle.
    pub fn push<S: ByteSource>(
        &self,
        index: usize,
        job: (MessageId, SizeHint),
        source: &Arc<S>,
        runtime: &tokio::runtime::Handle,
    ) {
        let mut state = lock(&self.state);
        if state.jobs.insert(index, job).is_none() {
            self.pool.counters.queued.fetch_add(1, Ordering::Relaxed);
        }
        if !state.feeding {
            state.feeding = true;
            self.pool.counters.streams.fetch_add(1, Ordering::Relaxed);
            runtime.spawn(feed(self.pool.clone(), self.state.clone(), source.clone()));
        }
    }

    /// The stream has moved on: drop every planned fetch not yet started, and
    /// abort the ones already running. Those were for the old position; left
    /// running, they hold connections the read at the new position is queued
    /// behind (a cold seek read took 5-7 s on the bench, WI-4457).
    pub fn clear(&self) {
        let mut state = lock(&self.state);
        let dropped = state.jobs.len() as u64;
        state.jobs.clear();
        let counters = &self.pool.counters;
        counters.queued.fetch_sub(dropped, Ordering::Relaxed);
        counters.dropped.fetch_add(dropped, Ordering::Relaxed);
        let mut cancelled = 0u64;
        for handle in state.running.drain(..) {
            if !handle.is_finished() {
                handle.abort();
                cancelled += 1;
            }
        }
        counters.cancelled.fetch_add(cancelled, Ordering::Relaxed);
    }
}

/// A closed volume's lane stops taking turns from live streams: what it
/// still holds is dropped, and its feeder exits at its next look.
impl Drop for Lane {
    fn drop(&mut self) {
        self.clear();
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
                counters.streams.fetch_sub(1, Ordering::Relaxed);
                return;
            }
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
            if pool.readers.waiting.load(Ordering::SeqCst) == 0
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
            Some(permit) => state.jobs.pop_first().map(|(_, job)| (job, permit)),
            None => None,
        };
        let Some(((id, hint), permit)) = job else {
            let left = state.jobs.len() as u64;
            state.jobs.clear();
            state.feeding = false;
            counters.queued.fetch_sub(left, Ordering::Relaxed);
            counters.streams.fetch_sub(1, Ordering::Relaxed);
            return;
        };
        counters.queued.fetch_sub(1, Ordering::Relaxed);
        counters.in_flight.fetch_add(1, Ordering::Relaxed);
        nzbvfs_article::telemetry::global().readahead_segment_consumed();
        let flight = Flight {
            counters: counters.clone(),
            _permit: permit,
        };
        let source = source.clone();
        let handle = tokio::spawn(async move {
            // The flight lives in the task, so an abort drops it as well as a
            // finished fetch does. The result lands in the cache; a failure is
            // retried, with repair, by the read that needs the article.
            let _flight = flight;
            let _ = source.fetch(&id, hint).await;
        });
        state.running.retain(|running| !running.is_finished());
        state.running.push(handle.abort_handle());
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
