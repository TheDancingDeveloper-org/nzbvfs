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

use std::collections::VecDeque;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};

use tokio::sync::Semaphore;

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
}

#[derive(Default)]
struct Counters {
    queued: AtomicU64,
    in_flight: AtomicU64,
    streams: AtomicU64,
    dropped: AtomicU64,
}

/// The shared budget. Cheap to clone; every clone is the same budget.
#[derive(Clone)]
pub(crate) struct PrefetchPool {
    permits: Arc<Semaphore>,
    capacity: usize,
    counters: Arc<Counters>,
}

impl PrefetchPool {
    /// A budget of `capacity` background fetches. `capacity` is at least 1.
    pub fn new(capacity: usize) -> Self {
        let capacity = capacity.max(1);
        PrefetchPool {
            permits: Arc::new(Semaphore::new(capacity)),
            capacity,
            counters: Arc::new(Counters::default()),
        }
    }

    pub fn stats(&self) -> PrefetchStats {
        let c = &self.counters;
        PrefetchStats {
            capacity: self.capacity as u64,
            queued: c.queued.load(Ordering::Relaxed),
            in_flight: c.in_flight.load(Ordering::Relaxed),
            streams: c.streams.load(Ordering::Relaxed),
            dropped: c.dropped.load(Ordering::Relaxed),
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
    jobs: VecDeque<(MessageId, SizeHint)>,
    /// A feeder task is running for this lane.
    feeding: bool,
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
        job: (MessageId, SizeHint),
        source: &Arc<S>,
        runtime: &tokio::runtime::Handle,
    ) {
        let mut state = lock(&self.state);
        state.jobs.push_back(job);
        self.pool.counters.queued.fetch_add(1, Ordering::Relaxed);
        if !state.feeding {
            state.feeding = true;
            self.pool.counters.streams.fetch_add(1, Ordering::Relaxed);
            runtime.spawn(feed(self.pool.clone(), self.state.clone(), source.clone()));
        }
    }

    /// Drop every planned fetch not yet started: the stream has moved on.
    pub fn clear(&self) {
        let mut state = lock(&self.state);
        let dropped = state.jobs.len() as u64;
        state.jobs.clear();
        let counters = &self.pool.counters;
        counters.queued.fetch_sub(dropped, Ordering::Relaxed);
        counters.dropped.fetch_add(dropped, Ordering::Relaxed);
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
        let job = {
            let mut state = lock(&state);
            let job = permit.as_ref().and_then(|_| state.jobs.pop_front());
            if job.is_none() {
                let left = state.jobs.len() as u64;
                state.jobs.clear();
                state.feeding = false;
                counters.queued.fetch_sub(left, Ordering::Relaxed);
                counters.streams.fetch_sub(1, Ordering::Relaxed);
            }
            job
        };
        let (Some((id, hint)), Some(permit)) = (job, permit) else {
            return;
        };
        counters.queued.fetch_sub(1, Ordering::Relaxed);
        counters.in_flight.fetch_add(1, Ordering::Relaxed);
        nzbvfs_article::telemetry::global().readahead_segment_consumed();
        let source = source.clone();
        let counters = counters.clone();
        tokio::spawn(async move {
            // The result lands in the cache; a failure is retried, with
            // repair, by the read that needs the article.
            let _ = source.fetch(&id, hint).await;
            counters.in_flight.fetch_sub(1, Ordering::Relaxed);
            drop(permit);
        });
    }
}
