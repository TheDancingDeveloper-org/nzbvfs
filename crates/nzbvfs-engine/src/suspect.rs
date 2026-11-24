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
        ReadError::Repair { detail } => detail.contains("does not cover this volume"),
        _ => false,
    }
}

#[derive(Default)]
struct State {
    /// Every release ever queued: the once-per-release guard.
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

    /// Take every queued release id.
    pub fn take(&self) -> Vec<String> {
        self.0
            .lock()
            .map(|mut state| state.pending.drain(..).collect())
            .unwrap_or_default()
    }
}
