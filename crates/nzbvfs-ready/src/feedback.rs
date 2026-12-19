//! Read-failure feedback (WI-5513, ED-2): a ready path whose reads fail for
//! good is reported to nzbvault's `/ready/feedback`, once per slot and
//! binding rev, so nzbvault re-verifies the release and can fail the slot
//! over. Repeated reads of a broken path never post again.
//!
//! nzbvault takes two reasons: `health` and `size_mismatch`. A read that
//! finds articles gone (nzbvfs-http's `missing_articles`) is sent as
//! `health`, the same reason the intake uses for an unrecoverable NZB.

use std::collections::HashSet;
use std::sync::{Arc, Mutex, PoisonError};

use nzbvfs_http::{ReadyFailureReason, ReadyFailureSink, ReadyReadFailure};

use crate::api::{Feedback, FeedbackKind, PLANNER, ReadyApi};

/// nzbvault's reason for a ready-path read failure.
pub fn wire_reason(reason: ReadyFailureReason) -> &'static str {
    match reason {
        ReadyFailureReason::MissingArticles => "health",
        ReadyFailureReason::SizeMismatch => "size_mismatch",
    }
}

/// The feedback body for a failure.
pub fn feedback_for(failure: &ReadyReadFailure) -> Feedback {
    let size_mismatch = failure.reason == ReadyFailureReason::SizeMismatch;
    let as_i64 = |n: u64| i64::try_from(n).unwrap_or(i64::MAX);
    Feedback {
        release_id: failure.binding.release_id.clone(),
        nzb_sha256: failure.binding.nzb_sha256.clone(),
        reason: wire_reason(failure.reason).into(),
        kind: match failure.reason {
            ReadyFailureReason::MissingArticles => FeedbackKind::MissingArticles,
            ReadyFailureReason::SizeMismatch => FeedbackKind::SizeMismatch,
        },
        advertised_size: if size_mismatch {
            as_i64(failure.binding.size)
        } else {
            0
        },
        actual_size: if size_mismatch {
            failure.actual_size.map_or(0, as_i64)
        } else {
            0
        },
        planner: PLANNER.into(),
        detail: failure.detail.clone(),
        offset: failure.offset,
    }
}

/// Posts read-failure feedback, once per `(slot, binding_rev)`.
///
/// The post runs on a thread of its own, so the read path never waits on
/// nzbvault. A post that fails is forgotten, so the next failing read of the
/// same binding tries again; one that succeeds is never repeated while this
/// process lives. A rebind (a new rev) is a new key.
#[derive(Clone)]
pub struct ReadFeedback {
    api: Arc<dyn ReadyApi>,
    sent: Arc<Mutex<HashSet<(String, i64)>>>,
}

impl ReadFeedback {
    pub fn new(api: Arc<dyn ReadyApi>) -> Self {
        ReadFeedback {
            api,
            sent: Arc::new(Mutex::new(HashSet::new())),
        }
    }

    /// Claim the key; `false` when it is already sent or in flight.
    fn claim(&self, key: &(String, i64)) -> bool {
        self.sent
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(key.clone())
    }

    fn release(&self, key: &(String, i64)) {
        self.sent
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .remove(key);
    }

    /// Post `failure` now, on this thread, unless its binding was already
    /// reported. `true` when this call posted it.
    pub fn post(&self, failure: &ReadyReadFailure) -> bool {
        let key = (failure.binding.slot.clone(), failure.binding.binding_rev);
        if !self.claim(&key) {
            return false;
        }
        self.send(&key, failure)
    }

    fn send(&self, key: &(String, i64), failure: &ReadyReadFailure) -> bool {
        let feedback = feedback_for(failure);
        match self.api.feedback(&feedback) {
            Ok(()) => {
                log::warn!(
                    "nzbvfs-ready: slot={} rev={} release={} reported to nzbvault: {} ({})",
                    failure.binding.slot,
                    failure.binding.binding_rev,
                    failure.binding.release_id,
                    feedback.reason,
                    failure.detail
                );
                true
            }
            Err(error) => {
                log::warn!(
                    "nzbvfs-ready: slot={} rev={} release={} feedback failed: {error}",
                    failure.binding.slot,
                    failure.binding.binding_rev,
                    failure.binding.release_id
                );
                self.release(key);
                false
            }
        }
    }
}

impl ReadyFailureSink for ReadFeedback {
    fn read_failed(&self, failure: ReadyReadFailure) {
        let key = (failure.binding.slot.clone(), failure.binding.binding_rev);
        if !self.claim(&key) {
            return;
        }
        let this = self.clone();
        let claimed = key.clone();
        let spawned = std::thread::Builder::new()
            .name("nzbvfs-ready-feedback".into())
            .spawn(move || {
                this.send(&claimed, &failure);
            });
        if let Err(error) = spawned {
            log::warn!("nzbvfs-ready: cannot start the feedback thread: {error}");
            self.release(&key);
        }
    }
}
