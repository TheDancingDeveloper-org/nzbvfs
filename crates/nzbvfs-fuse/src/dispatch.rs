//! Serving FUSE reads off the session thread (WI-4442, #32).
//!
//! `fuser` delivers every request on one session thread. A read that waits on
//! the provider there parks the whole mount: four streams got less aggregate
//! throughput than one. [`ReadPool`] moves each read onto the runtime and
//! returns to the session loop at once; the reply is sent from the task when
//! the bytes arrive. A semaphore bounds how many reads hold a buffer and an
//! engine fetch at a time; requests beyond it wait in arrival order.
//!
//! Each FUSE request carries its own reply handle, so replies may complete in
//! any order. Data for one request is always written by that request's task,
//! and the kernel orders a file's page cache itself.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use nzbvfs_engine::{ArticleError, ByteSource, Member, ReadError};
use tokio::sync::Semaphore;

/// Default bound on reads served at once. Well above the kernel's own
/// background-request limit set at init, so the pool never throttles a mount
/// with the default kernel settings.
pub const DEFAULT_MAX_READS: usize = 64;

/// A bounded pool of in-flight member reads.
pub struct ReadPool {
    runtime: tokio::runtime::Handle,
    slots: Arc<Semaphore>,
    in_flight: Arc<AtomicUsize>,
}

/// How one read ran, for the log line of a failed read (WI-4527).
#[derive(Clone, Copy, Debug, Default)]
pub struct ReadTiming {
    /// Time waiting for a read slot before the read began.
    pub pool_wait: Duration,
    /// What the read's own article fetches did in the priority wrapper.
    pub fetches: nzbvfs_article::TraceSummary,
}

impl ReadTiming {
    /// `class=… admission_wait=…` for a WARN line. The wait is the longest
    /// any of the read's fetches queued for admission (so far, for one still
    /// queued when the read gave up).
    pub fn describe(&self) -> String {
        format!(
            "priority_class={} admission_wait={:?} unadmitted_fetches={} read_slot_wait={:?}",
            self.fetches.class_label(),
            self.fetches.max_wait,
            self.fetches.unadmitted,
            self.pool_wait
        )
    }
}

impl ReadPool {
    /// A pool that serves at most `max_reads` reads at once on `runtime`.
    /// `0` is treated as `1`.
    pub fn new(runtime: tokio::runtime::Handle, max_reads: usize) -> Self {
        ReadPool {
            runtime,
            slots: Arc::new(Semaphore::new(max_reads.max(1))),
            in_flight: Arc::new(AtomicUsize::new(0)),
        }
    }

    /// Reads that have been dispatched and not yet answered, queued ones
    /// included.
    pub fn in_flight(&self) -> usize {
        self.in_flight.load(Ordering::Relaxed)
    }

    /// Start a read of up to `size` bytes at `offset` and return at once.
    ///
    /// `done` runs on the runtime with the bytes read (short at the member
    /// end) or the error, and the time from dispatch to completion. A read
    /// that takes longer than `timeout` fails with
    /// [`ArticleError::Timeout`]. The buffer is allocated only once the read
    /// holds a slot, so a queue of waiting reads costs no memory.
    pub fn dispatch<S, F>(
        &self,
        member: Arc<Member<S>>,
        offset: u64,
        size: u32,
        timeout: Duration,
        done: F,
    ) where
        S: ByteSource,
        F: FnOnce(Result<Vec<u8>, ReadError>, Duration) + Send + 'static,
    {
        self.dispatch_traced(member, offset, size, timeout, move |outcome, elapsed, _| {
            done(outcome, elapsed)
        });
    }

    /// Like [`ReadPool::dispatch`], and `done` also gets how this read ran
    /// (WI-4527): the time it waited for a read slot and what its own article
    /// fetches did in the fetch-priority wrapper (class, queue wait).
    pub fn dispatch_traced<S, F>(
        &self,
        member: Arc<Member<S>>,
        offset: u64,
        size: u32,
        timeout: Duration,
        done: F,
    ) where
        S: ByteSource,
        F: FnOnce(Result<Vec<u8>, ReadError>, Duration, ReadTiming) + Send + 'static,
    {
        let slots = self.slots.clone();
        let in_flight = self.in_flight.clone();
        in_flight.fetch_add(1, Ordering::Relaxed);
        let started = Instant::now();
        self.runtime.spawn(async move {
            let trace = nzbvfs_article::ReadTrace::new();
            let mut pool_wait = Duration::ZERO;
            let outcome = match slots.acquire_owned().await {
                Ok(_slot) => {
                    pool_wait = started.elapsed();
                    nzbvfs_article::priority::with_trace(
                        trace.clone(),
                        read(&member, offset, size, timeout),
                    )
                    .await
                }
                // The semaphore is never closed; treat it like a stuck source.
                Err(_) => Err(ReadError::Article(ArticleError::Timeout)),
            };
            in_flight.fetch_sub(1, Ordering::Relaxed);
            done(
                outcome,
                started.elapsed(),
                ReadTiming {
                    pool_wait,
                    fetches: trace.summary(),
                },
            );
        });
    }
}

async fn read<S: ByteSource>(
    member: &Member<S>,
    offset: u64,
    size: u32,
    timeout: Duration,
) -> Result<Vec<u8>, ReadError> {
    let mut buf = vec![0u8; size as usize];
    match tokio::time::timeout(timeout, member.read_at(offset, &mut buf)).await {
        Ok(Ok(read)) => {
            buf.truncate(read);
            Ok(buf)
        }
        Ok(Err(error)) => Err(error),
        Err(_) => Err(ReadError::Article(ArticleError::Timeout)),
    }
}

/// A fixed set of worker threads for the metadata requests (WI-4488).
///
/// `fuser` 0.16 reads and dispatches every request on one session thread and
/// has no cloned-`/dev/fuse` worker loops (its own docs: "the filesystem
/// methods may run concurrent by spawning threads"). `lookup`, `getattr`,
/// `readdir` and `open` each wait on the catalogue, so one slow call parked
/// every later request, reads included. [`MetaPool`] runs them on `threads`
/// workers and returns the session thread to its loop at once; replies are
/// sent from the worker, and the kernel does not care about reply order.
///
/// Jobs queue in arrival order. A job that panics kills only its own worker
/// iteration: the worker catches it and the request is dropped, which `fuser`
/// answers with `EIO`.
pub struct MetaPool {
    sender: std::sync::mpsc::Sender<Job>,
}

type Job = Box<dyn FnOnce() + Send + 'static>;

impl MetaPool {
    /// Start `threads` workers (at least one).
    pub fn new(threads: usize) -> Self {
        let (sender, receiver) = std::sync::mpsc::channel::<Job>();
        let receiver = Arc::new(std::sync::Mutex::new(receiver));
        for index in 0..threads.max(1) {
            let receiver = receiver.clone();
            let spawned = std::thread::Builder::new()
                .name(format!("nzbvfs-fuse-{index}"))
                .spawn(move || {
                    loop {
                        // Hold the lock only to take one job, never to run it.
                        let job = match receiver.lock() {
                            Ok(guard) => guard.recv(),
                            Err(poisoned) => poisoned.into_inner().recv(),
                        };
                        let Ok(job) = job else { return };
                        if std::panic::catch_unwind(std::panic::AssertUnwindSafe(job)).is_err() {
                            log::error!("nzbvfs: a FUSE metadata request panicked");
                        }
                    }
                });
            if let Err(error) = spawned {
                log::error!("nzbvfs: cannot start FUSE worker {index}: {error}");
            }
        }
        MetaPool { sender }
    }

    /// Queue `job` for the next free worker.
    pub fn execute(&self, job: impl FnOnce() + Send + 'static) {
        // Workers outlive the pool's sender, so a send only fails if every
        // worker thread failed to start; the dropped job then drops its reply,
        // which answers the request with an error instead of hanging it.
        let _ = self.sender.send(Box::new(job));
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// N slow requests on N workers take about one request's time, not N.
    #[test]
    fn slow_jobs_run_in_parallel() {
        let pool = MetaPool::new(4);
        let (done, finished) = std::sync::mpsc::channel();
        let started = Instant::now();
        for _ in 0..4 {
            let done = done.clone();
            pool.execute(move || {
                std::thread::sleep(Duration::from_millis(300));
                let _ = done.send(());
            });
        }
        for _ in 0..4 {
            finished.recv_timeout(Duration::from_secs(5)).unwrap();
        }
        let elapsed = started.elapsed();
        assert!(
            elapsed < Duration::from_millis(700),
            "4 x 300 ms jobs took {elapsed:?}; they serialised"
        );
    }

    #[test]
    fn a_panicking_job_does_not_kill_its_worker() {
        let pool = MetaPool::new(1);
        pool.execute(|| panic!("boom"));
        let (done, finished) = std::sync::mpsc::channel();
        pool.execute(move || {
            let _ = done.send(());
        });
        finished.recv_timeout(Duration::from_secs(5)).unwrap();
    }
}
