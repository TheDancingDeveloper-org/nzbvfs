//! Background repair jobs (WI-4531): the repair an intake queued for a
//! Degraded release, kept so a restart can re-drive it and a failure is
//! recorded with a structured kind.

use rusqlite::params;

use crate::catalog::Catalog;
use crate::error::Result;

/// Where a repair job stands.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RepairJobState {
    /// Queued or running: a restart re-drives it.
    Queued,
    Repaired,
    Failed,
}

impl RepairJobState {
    pub fn as_str(self) -> &'static str {
        match self {
            RepairJobState::Queued => "queued",
            RepairJobState::Repaired => "repaired",
            RepairJobState::Failed => "failed",
        }
    }

    fn parse(text: &str) -> Option<Self> {
        match text {
            "queued" => Some(RepairJobState::Queued),
            "repaired" => Some(RepairJobState::Repaired),
            "failed" => Some(RepairJobState::Failed),
            _ => None,
        }
    }
}

/// One release's background repair.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RepairJob {
    pub nzo_id: String,
    /// The volume and segment the repair starts at.
    pub volume: usize,
    pub segment: usize,
    pub state: RepairJobState,
    /// `RepairFailure::kind`, or `aborted`, when the job failed.
    pub failure: Option<String>,
    pub detail: Option<String>,
    pub attempts: u32,
    pub updated_at: i64,
}

impl Catalog {
    /// Record a repair as queued, replacing any earlier job for the release.
    /// Each queueing counts as an attempt.
    pub fn queue_repair_job(
        &self,
        nzo_id: &str,
        volume: usize,
        segment: usize,
        now: i64,
    ) -> Result<()> {
        let connection = self.lock()?;
        connection.execute(
            "INSERT INTO repair_jobs (nzo_id, volume, segment, state, failure, detail, attempts, updated_at)
             VALUES (?1, ?2, ?3, 'queued', NULL, NULL, 1, ?4)
             ON CONFLICT (nzo_id) DO UPDATE SET
                volume = excluded.volume, segment = excluded.segment,
                state = 'queued', failure = NULL, detail = NULL,
                attempts = repair_jobs.attempts + 1, updated_at = excluded.updated_at",
            params![nzo_id, volume as i64, segment as i64, now],
        )?;
        Ok(())
    }

    /// Record how a queued repair ended. A job that is not there is left
    /// alone.
    pub fn finish_repair_job(
        &self,
        nzo_id: &str,
        state: RepairJobState,
        failure: Option<&str>,
        detail: Option<&str>,
        now: i64,
    ) -> Result<()> {
        let connection = self.lock()?;
        connection.execute(
            "UPDATE repair_jobs SET state = ?2, failure = ?3, detail = ?4, updated_at = ?5
             WHERE nzo_id = ?1",
            params![nzo_id, state.as_str(), failure, detail, now],
        )?;
        Ok(())
    }

    pub fn repair_job(&self, nzo_id: &str) -> Result<Option<RepairJob>> {
        Ok(self
            .repair_jobs_where("WHERE nzo_id = ?1", Some(nzo_id))?
            .into_iter()
            .next())
    }

    /// Jobs a restart must re-drive: queued and not finished, oldest first.
    pub fn pending_repair_jobs(&self) -> Result<Vec<RepairJob>> {
        self.repair_jobs_where("WHERE state = 'queued'", None)
    }

    fn repair_jobs_where(&self, clause: &str, arg: Option<&str>) -> Result<Vec<RepairJob>> {
        let connection = self.lock()?;
        let sql = format!(
            "SELECT nzo_id, volume, segment, state, failure, detail, attempts, updated_at
             FROM repair_jobs {clause} ORDER BY updated_at, nzo_id"
        );
        let mut statement = connection.prepare(&sql)?;
        let read = |row: &rusqlite::Row<'_>| {
            let state: String = row.get(3)?;
            Ok(RepairJob {
                nzo_id: row.get(0)?,
                volume: usize::try_from(row.get::<_, i64>(1)?).unwrap_or(0),
                segment: usize::try_from(row.get::<_, i64>(2)?).unwrap_or(0),
                state: RepairJobState::parse(&state).unwrap_or(RepairJobState::Failed),
                failure: row.get(4)?,
                detail: row.get(5)?,
                attempts: u32::try_from(row.get::<_, i64>(6)?).unwrap_or(u32::MAX),
                updated_at: row.get(7)?,
            })
        };
        let rows = match arg {
            Some(arg) => statement
                .query_map([arg], read)?
                .collect::<std::result::Result<Vec<_>, _>>()?,
            None => statement
                .query_map([], read)?
                .collect::<std::result::Result<Vec<_>, _>>()?,
        };
        Ok(rows)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_job_is_queued_finished_and_requeued() {
        let catalog = Catalog::open_in_memory().unwrap();
        catalog.queue_repair_job("nzo1", 0, 3, 10).unwrap();
        assert_eq!(catalog.pending_repair_jobs().unwrap().len(), 1);
        catalog
            .finish_repair_job(
                "nzo1",
                RepairJobState::Failed,
                Some("too_large"),
                Some("needs more memory"),
                11,
            )
            .unwrap();
        assert!(catalog.pending_repair_jobs().unwrap().is_empty());
        let job = catalog.repair_job("nzo1").unwrap().unwrap();
        assert_eq!(job.failure.as_deref(), Some("too_large"));
        catalog.queue_repair_job("nzo1", 0, 3, 12).unwrap();
        let job = catalog.repair_job("nzo1").unwrap().unwrap();
        assert_eq!(
            (job.state, job.attempts, job.failure),
            (RepairJobState::Queued, 2, None)
        );
    }
}
