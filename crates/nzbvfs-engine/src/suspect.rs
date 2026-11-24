//! Releases a read proved bad (WI-4533): a read that ends in "the PAR2 set
//! does not cover this volume" or "article missing on every server" passed
//! intake wrongly (its check was sampled). The release is marked suspect and
//! queued, at most once, for a full unsampled intake re-check. The owner of
//! the queue (the SAB layer) drains it with [`Engine::take_recheck_requests`].

use std::collections::{HashSet, VecDeque};
use std::sync::Mutex;

use crate::error::ReadError;
use crate::source::ArticleError;

/// Whether a read failure shows the release is incomplete.
pub fn is_suspect_failure(error: &ReadError) -> bool {
    match error {
        ReadError::Article(ArticleError::Missing { tried }) => !tried.is_empty(),
        ReadError::RepairNotCovered => true,
        _ => false,
    }
}

#[derive(Default)]
struct State {
    /// Releases queued whose re-check is not finished or forgotten: the
    /// once-per-release guard.
    seen: HashSet<String>,
    pending: VecDeque<String>,
}

/// The engine's queue of releases awaiting a full intake re-check.
#[derive(Default)]
pub struct RecheckQueue(Mutex<State>);

impl RecheckQueue {
    /// Queue `release_id` for a full re-check. False when it was queued before.
    pub fn request(&self, release_id: &str) -> bool {
        let Ok(mut state) = self.0.lock() else {
            return false;
        };
        if !state.seen.insert(release_id.to_string()) {
            return false;
        }
        state.pending.push_back(release_id.to_string());
        true
    }

    /// Drop `release_id` from the once-per-release guard and the pending
    /// list, so the set stays bounded by the releases awaiting a re-check.
    /// Called when its re-check completes, or it is replaced or deleted.
    pub fn forget(&self, release_id: &str) {
        if let Ok(mut state) = self.0.lock() {
            state.seen.remove(release_id);
            state.pending.retain(|id| id != release_id);
        }
    }

    /// How many releases the once-per-release guard holds.
    pub fn tracked(&self) -> usize {
        self.0.lock().map(|state| state.seen.len()).unwrap_or(0)
    }

    /// Take every queued release id.
    pub fn take(&self) -> Vec<String> {
        self.0
            .lock()
            .map(|mut state| state.pending.drain(..).collect())
            .unwrap_or_default()
    }
}
