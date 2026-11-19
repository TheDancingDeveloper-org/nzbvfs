//! PAR2 block repair: the par-rs door, its bounds, and the counters.
//!
//! `par-rs` reconstructs slices from the present input slices and the recovery
//! slices that cover them. This module gives the engine one entry point with a
//! process-wide kernel, a per-title budget and the counters the SAB `/metrics`
//! page reports. The policy — which slices are wanted, which volumes to fetch —
//! belongs to the engine, which knows the release layout; nothing here fetches.

use std::collections::VecDeque;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Mutex, OnceLock};
use std::time::{Duration, Instant};

use par_rs::gf16::simd::Kernel;
pub use par_rs::repair::RepairError;

use crate::yenc::Decoded;
use nzbvfs_nzb::MessageId;

/// Reconstruct `wanted` slices.
///
/// Every `present` slice is `slice_size` bytes and is addressed by its global
/// index; `recovery` carries `(exponent, slice bytes)` for the recovery slices
/// on hand. The result is `(global index, bytes)` for each wanted slice.
pub fn repair_blocks(
    slice_size: usize,
    total: usize,
    present: &[(usize, &[u8])],
    recovery: &[(u32, &[u8])],
    wanted: &[usize],
) -> Result<Vec<(usize, Vec<u8>)>, RepairError> {
    par_rs::repair::repair_selected_slices(slice_size, total, present, recovery, wanted, kernel())
}

/// The GF(2^16) kernel, chosen once. Detection runs a self-test per candidate
/// instruction set, so doing it per repair would be the dominant cost of a
/// small repair.
pub fn kernel() -> &'static Kernel {
    static KERNEL: OnceLock<Kernel> = OnceLock::new();
    KERNEL.get_or_init(Kernel::detect)
}

/// Where a repaired article goes so the next read is served from memory or
/// the segment cache rather than fetched or repaired again.
pub trait RepairSink: Send + Sync {
    fn store(&self, id: &MessageId, decoded: &Decoded);
}

/// A sliding one-hour window over repair blocks, per title.
///
/// `max_blocks_per_hour` is a hard bound: a title that needs more parity than
/// that in an hour is reported degraded instead of spending the whole night
/// downloading recovery volumes.
#[derive(Debug)]
pub struct RepairBudget {
    max_blocks_per_hour: u32,
    taken: Mutex<VecDeque<(Instant, u32)>>,
    window: Duration,
}

impl RepairBudget {
    pub fn new(max_blocks_per_hour: u32) -> Self {
        RepairBudget {
            max_blocks_per_hour,
            taken: Mutex::new(VecDeque::new()),
            window: Duration::from_secs(3600),
        }
    }

    pub fn max_blocks_per_hour(&self) -> u32 {
        self.max_blocks_per_hour
    }

    /// Take `blocks` from the window, or refuse when they do not fit.
    ///
    /// A refusal takes nothing; the caller reports `budget_denied`. A zero
    /// block request is always allowed and records nothing.
    pub fn try_take(&self, blocks: usize) -> bool {
        if blocks == 0 {
            return true;
        }
        let Ok(blocks) = u32::try_from(blocks) else {
            return false;
        };
        if blocks > self.max_blocks_per_hour {
            return false;
        }
        let now = Instant::now();
        let mut taken = self
            .taken
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        while let Some((at, _)) = taken.front() {
            if now.duration_since(*at) < self.window {
                break;
            }
            taken.pop_front();
        }
        let spent: u32 = taken.iter().map(|(_, blocks)| blocks).sum();
        if spent.saturating_add(blocks) > self.max_blocks_per_hour {
            return false;
        }
        taken.push_back((now, blocks));
        true
    }

    /// Blocks taken inside the current window.
    pub fn spent(&self) -> u32 {
        let now = Instant::now();
        let taken = self
            .taken
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        taken
            .iter()
            .filter(|(at, _)| now.duration_since(*at) < self.window)
            .map(|(_, blocks)| blocks)
            .sum()
    }
}

/// What repair has done, and why it stopped.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct RepairMetrics {
    pub attempts: u64,
    pub succeeded: u64,
    pub failed: u64,
    pub blocks: u64,
    pub bytes: u64,
    pub budget_denied: u64,
    pub deadline_exceeded: u64,
    pub too_large: u64,
}

#[derive(Debug, Default)]
pub struct RepairCounters {
    attempts: AtomicU64,
    succeeded: AtomicU64,
    failed: AtomicU64,
    blocks: AtomicU64,
    bytes: AtomicU64,
    budget_denied: AtomicU64,
    deadline_exceeded: AtomicU64,
    too_large: AtomicU64,
}

impl RepairCounters {
    pub fn attempt(&self) {
        self.attempts.fetch_add(1, Ordering::Relaxed);
    }

    pub fn succeed(&self, blocks: usize, bytes: usize) {
        self.succeeded.fetch_add(1, Ordering::Relaxed);
        self.blocks
            .fetch_add(u64::try_from(blocks).unwrap_or(u64::MAX), Ordering::Relaxed);
        self.bytes
            .fetch_add(u64::try_from(bytes).unwrap_or(u64::MAX), Ordering::Relaxed);
    }

    pub fn fail(&self) {
        self.failed.fetch_add(1, Ordering::Relaxed);
    }

    pub fn budget_denied(&self) {
        self.budget_denied.fetch_add(1, Ordering::Relaxed);
    }

    pub fn deadline_exceeded(&self) {
        self.deadline_exceeded.fetch_add(1, Ordering::Relaxed);
    }

    pub fn too_large(&self) {
        self.too_large.fetch_add(1, Ordering::Relaxed);
    }

    pub fn snapshot(&self) -> RepairMetrics {
        RepairMetrics {
            attempts: self.attempts.load(Ordering::Relaxed),
            succeeded: self.succeeded.load(Ordering::Relaxed),
            failed: self.failed.load(Ordering::Relaxed),
            blocks: self.blocks.load(Ordering::Relaxed),
            bytes: self.bytes.load(Ordering::Relaxed),
            budget_denied: self.budget_denied.load(Ordering::Relaxed),
            deadline_exceeded: self.deadline_exceeded.load(Ordering::Relaxed),
            too_large: self.too_large.load(Ordering::Relaxed),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn budget_is_a_hard_hourly_bound() {
        let budget = RepairBudget::new(3);
        assert!(budget.try_take(2));
        assert!(!budget.try_take(2));
        assert!(budget.try_take(1));
        assert_eq!(budget.spent(), 3);
        assert!(!budget.try_take(1));
        assert!(budget.try_take(0));
    }

    #[test]
    fn budget_denies_more_than_it_could_ever_hold() {
        let budget = RepairBudget::new(2);
        assert!(!budget.try_take(3));
        assert_eq!(budget.spent(), 0);
    }

    #[test]
    fn repair_reconstructs_one_missing_slice_from_one_recovery_slice() {
        // Two input slices, one missing; exponent 0 is the XOR of all inputs,
        // so the missing slice is recovery XOR present.
        let slice = 8usize;
        let a = [1u8, 2, 3, 4, 5, 6, 7, 8];
        let b = [9u8, 10, 11, 12, 13, 14, 15, 16];
        let mut r0 = vec![0u8; slice];
        par_rs::repair::xor_into(&mut r0, &a);
        par_rs::repair::xor_into(&mut r0, &b);
        let out = repair_blocks(slice, 2, &[(0, &a)], &[(0, &r0)], &[1])
            .expect("one missing slice with exponent 0");
        assert_eq!(out, vec![(1, b.to_vec())]);
    }
}
