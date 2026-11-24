//! Swap state machine driver (WI-4539). Each step is recorded in the
//! catalogue before the next runs; the master flag is checked before every
//! step, so turning it off stops the swap at its recorded step and turning it
//! on resumes there with no step repeated.
//!
//! The driver performs no arr write itself. The step executor is supplied by
//! the caller; no executor exists in this build that writes to an arr.

use nzbvfs_catalog::{Catalog, CatalogError, SwapState};

/// Runs one step's effect. An `Err` leaves the step unrecorded, so the next
/// cycle tries it again (each step must check the arr first).
pub trait StepExecutor {
    fn run(&mut self, step: &str) -> Result<(), String>;
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum DriveOutcome {
    /// Every step is recorded and the swap is finished.
    Done,
    /// The flag was off; the swap waits at `after` (empty: before step one).
    Paused { after: String },
    /// A step failed; the error is recorded and the step is retried later.
    Failed { step: String, error: String },
}

#[derive(Debug)]
pub enum DriveError {
    Catalog(CatalogError),
    /// The recorded step is not one of this direction's steps.
    UnknownStep(String),
}

impl std::fmt::Display for DriveError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            DriveError::Catalog(e) => write!(f, "{e}"),
            DriveError::UnknownStep(s) => write!(f, "recorded swap step {s:?} is not a known step"),
        }
    }
}
impl std::error::Error for DriveError {}
impl From<CatalogError> for DriveError {
    fn from(e: CatalogError) -> Self {
        DriveError::Catalog(e)
    }
}

pub struct SwapId<'a> {
    pub series_key: &'a str,
    pub season: u32,
    pub episode: u32,
    pub direction: &'a str,
}

/// Start the swap if it is new, then run its remaining steps in order.
/// `enabled` is the live master flag, read before every step.
pub fn drive_swap(
    catalog: &Catalog,
    id: &SwapId<'_>,
    steps: &[&str],
    enabled: &dyn Fn() -> bool,
    exec: &mut dyn StepExecutor,
    now: &dyn Fn() -> i64,
) -> Result<DriveOutcome, DriveError> {
    catalog.start_swap(id.series_key, id.season, id.episode, id.direction, now())?;
    let record = catalog
        .swap(id.series_key, id.season, id.episode)?
        .ok_or_else(|| DriveError::UnknownStep(String::new()))?;
    if record.state != SwapState::Active {
        return Ok(DriveOutcome::Done);
    }
    let mut next = if record.step.is_empty() {
        0
    } else {
        steps
            .iter()
            .position(|s| *s == record.step)
            .ok_or_else(|| DriveError::UnknownStep(record.step.clone()))?
            + 1
    };
    let mut after = record.step;
    while next < steps.len() {
        if !enabled() {
            return Ok(DriveOutcome::Paused { after });
        }
        let step = steps[next];
        if let Err(error) = exec.run(step) {
            catalog.record_swap_error(id.series_key, id.season, id.episode, &error, now())?;
            return Ok(DriveOutcome::Failed {
                step: step.to_string(),
                error,
            });
        }
        catalog.record_swap_step(id.series_key, id.season, id.episode, step, now())?;
        after = step.to_string();
        next += 1;
    }
    catalog.finish_swap(id.series_key, id.season, id.episode, SwapState::Done, now())?;
    Ok(DriveOutcome::Done)
}
