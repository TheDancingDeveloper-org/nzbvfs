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
        let slots = self.slots.clone();
        let in_flight = self.in_flight.clone();
        in_flight.fetch_add(1, Ordering::Relaxed);
        let started = Instant::now();
        self.runtime.spawn(async move {
            let outcome = match slots.acquire_owned().await {
                Ok(_slot) => read(&member, offset, size, timeout).await,
                // The semaphore is never closed; treat it like a stuck source.
                Err(_) => Err(ReadError::Article(ArticleError::Timeout)),
            };
            in_flight.fetch_sub(1, Ordering::Relaxed);
            done(outcome, started.elapsed());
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
