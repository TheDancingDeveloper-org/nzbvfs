use std::collections::HashMap;
use std::sync::Mutex;
use std::time::{Duration, Instant};

use nzbvfs_nzb::MessageId;

/// Bounded, expiring memory of `(message-id, server)` pairs the server said
/// it did not have (or served corrupt). Atlas's pool is not asked again for
/// that pair until the TTL passes.
#[derive(Debug)]
pub struct MissCache {
    ttl: Duration,
    entries: Mutex<HashMap<(MessageId, String), Instant>>,
}

impl MissCache {
    pub fn new(ttl: Duration) -> Self {
        MissCache {
            ttl,
            entries: Mutex::new(HashMap::new()),
        }
    }

    pub fn is_missing(&self, id: &MessageId, server: &str) -> bool {
        if self.ttl.is_zero() {
            return false;
        }
        let now = Instant::now();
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
        let now = Instant::now();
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
