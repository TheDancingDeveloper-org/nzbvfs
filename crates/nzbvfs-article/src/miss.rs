use std::collections::HashMap;
use std::fmt;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use nzbvfs_nzb::MessageId;

/// Where the miss cache reads "now" from. The default is the wall clock; a
/// test injects a clock it can advance, so a TTL cannot expire early under
/// CI load.
pub trait Clock: Send + Sync + fmt::Debug {
    fn now(&self) -> Instant;
}

/// The wall clock.
#[derive(Clone, Copy, Debug, Default)]
pub struct SystemClock;

impl Clock for SystemClock {
    fn now(&self) -> Instant {
        Instant::now()
    }
}

/// Bounded, expiring memory of `(message-id, server)` pairs the server said
/// it did not have (or served corrupt). Atlas's pool is not asked again for
/// that pair until the TTL passes.
#[derive(Debug)]
pub struct MissCache {
    ttl: Duration,
    clock: Arc<dyn Clock>,
    entries: Mutex<HashMap<(MessageId, String), Instant>>,
}

impl MissCache {
    pub fn new(ttl: Duration) -> Self {
        Self::with_clock(ttl, Arc::new(SystemClock))
    }

    pub fn with_clock(ttl: Duration, clock: Arc<dyn Clock>) -> Self {
        MissCache {
            ttl,
            clock,
            entries: Mutex::new(HashMap::new()),
        }
    }

    pub fn is_missing(&self, id: &MessageId, server: &str) -> bool {
        if self.ttl.is_zero() {
            return false;
        }
        let now = self.clock.now();
        let mut entries = self.entries.lock().expect("miss cache poisoned");
        match entries.get(&(id.clone(), server.to_string())) {
            Some(&until) if until > now => true,
            Some(_) => {
                entries.remove(&(id.clone(), server.to_string()));
                false
            }
            None => false,
        }
    }

    pub fn insert(&self, id: &MessageId, server: &str) {
        if self.ttl.is_zero() {
            return;
        }
        let now = self.clock.now();
        let mut entries = self.entries.lock().expect("miss cache poisoned");
        if entries.len() >= 4096 {
            entries.retain(|_, until| *until > now);
        }
        entries.insert((id.clone(), server.to_string()), now + self.ttl);
    }

    /// Number of entries, expired ones included.
    pub fn len(&self) -> usize {
        self.entries.lock().expect("miss cache poisoned").len()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}
