//! Candidate sets (WI-4576): a slot is one watchable thing and owns the
//! library path; it has ranked candidates, exactly one of them active.
//!
//! Everything here sits behind the `candidates.enabled` flag, default off, and
//! off means absent: the tables exist only after
//! [`Catalog::enable_candidates_schema`], which the app calls only with the
//! flag on. Until then every write returns
//! [`CatalogError::CandidatesDisabled`], [`Catalog::resolve_path`] is plain
//! [`Catalog::member`], and no row or table is written.
//!
//! Atomicity: the active candidate is one pointer on the slot
//! (`candidate_slots.active_candidate_id`), changed in one statement inside an
//! immediate transaction, so a reader sees one active candidate or none and
//! never two.

use rusqlite::{Connection, OptionalExtension, Transaction, TransactionBehavior, params};

use crate::catalog::{Catalog, MEMBER_COLUMNS, build_member, raw_member};
use crate::error::{CatalogError, Result};
use crate::model::Member;
use crate::path::normalize;

const CANDIDATE_MIGRATIONS: &[(u32, &str)] =
    &[(1, include_str!("../migrations/candidates/0001_slots.sql"))];

/// What a slot stands for.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SlotKind {
    Episode,
    Movie,
}

impl SlotKind {
    pub fn as_str(self) -> &'static str {
        match self {
            SlotKind::Episode => "episode",
            SlotKind::Movie => "movie",
        }
    }
    fn parse(text: &str) -> Self {
        if text == "episode" {
            SlotKind::Episode
        } else {
            SlotKind::Movie
        }
    }
}

/// One slot: the library path and which candidate serves it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Slot {
    pub id: i64,
    pub path: String,
    pub kind: SlotKind,
    pub title: String,
    pub season: Option<u32>,
    pub episode: Option<u32>,
    pub active_candidate_id: Option<i64>,
    pub created_at: i64,
}

/// An ingested release, or a search result remembered for a later grab.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CandidateKind {
    Ingested,
    Remembered,
}

/// One ranked candidate of a slot.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Candidate {
    pub id: i64,
    pub slot_id: i64,
    pub rank: u32,
    pub kind: CandidateKind,
    pub release_name: String,
    pub quality: Option<String>,
    pub size: Option<u64>,
    pub indexer: Option<String>,
    /// Ingested: the member the path resolves to; `None` once it is gone.
    pub main_member_id: Option<i64>,
    /// Ingested: every member of the release.
    pub member_ids: Vec<i64>,
    pub grabbed_at: Option<i64>,
    /// Remembered: the indexer's guid for the result.
    pub guid: Option<String>,
    /// Remembered: age of the result in days.
    pub age_days: Option<u32>,
    pub demoted_at: Option<i64>,
    pub demote_reason: Option<String>,
    pub created_at: i64,
}

impl Candidate {
    pub fn is_demoted(&self) -> bool {
        self.demoted_at.is_some()
    }
}

/// A candidate to add. Build with [`NewCandidate::ingested`] or
/// [`NewCandidate::remembered`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct NewCandidate {
    /// Insert at this rank, moving the candidates at or after it down by one.
    /// `None` appends after the last.
    pub rank: Option<u32>,
    pub kind: CandidateKind,
    pub release_name: String,
    pub quality: Option<String>,
    pub size: Option<u64>,
    pub indexer: Option<String>,
    pub main_member_id: Option<i64>,
    pub member_ids: Vec<i64>,
    pub grabbed_at: Option<i64>,
    pub guid: Option<String>,
    pub age_days: Option<u32>,
}

impl NewCandidate {
    /// An ingested release whose main member is `main_member_id`.
    pub fn ingested(
        release_name: impl Into<String>,
        main_member_id: i64,
        member_ids: Vec<i64>,
        grabbed_at: i64,
    ) -> Self {
        NewCandidate {
            rank: None,
            kind: CandidateKind::Ingested,
            release_name: release_name.into(),
            quality: None,
            size: None,
            indexer: None,
            main_member_id: Some(main_member_id),
            member_ids,
            grabbed_at: Some(grabbed_at),
            guid: None,
            age_days: None,
        }
    }

    /// A search result not yet grabbed.
    pub fn remembered(
        release_name: impl Into<String>,
        indexer: impl Into<String>,
        guid: impl Into<String>,
        size: u64,
        age_days: u32,
    ) -> Self {
        NewCandidate {
            rank: None,
            kind: CandidateKind::Remembered,
            release_name: release_name.into(),
            quality: None,
            size: Some(size),
            indexer: Some(indexer.into()),
            main_member_id: None,
            member_ids: Vec::new(),
            grabbed_at: None,
            guid: Some(guid.into()),
            age_days: Some(age_days),
        }
    }

    pub fn at_rank(mut self, rank: u32) -> Self {
        self.rank = Some(rank);
        self
    }

    pub fn with_quality(mut self, quality: impl Into<String>) -> Self {
        self.quality = Some(quality.into());
        self
    }

    pub fn with_size(mut self, size: u64) -> Self {
        self.size = Some(size);
        self
    }

    pub fn with_indexer(mut self, indexer: impl Into<String>) -> Self {
        self.indexer = Some(indexer.into());
        self
    }
}

const SLOT_COLUMNS: &str =
    "id, path, kind, title, season, episode, active_candidate_id, created_at";

const CANDIDATE_COLUMNS: &str = "id, slot_id, rank, kind, release_name, quality, size, indexer, \
     main_member_id, grabbed_at, guid, age_days, demoted_at, demote_reason, created_at";

/// A candidate whose main member can be served: ready, and no `unplayable`
/// health verdict. `c` is the candidates alias.
const PLAYABLE: &str = "c.kind = 'ingested' AND c.demoted_at IS NULL AND EXISTS (
        SELECT 1 FROM members m WHERE m.id = c.main_member_id AND m.state = 'ready'
          AND NOT EXISTS (SELECT 1 FROM member_health h
                          WHERE h.member_id = m.id AND h.state = 'unplayable'))";

fn count(value: i64) -> u32 {
    u32::try_from(value).unwrap_or(u32::MAX)
}

fn to_i64(value: u64) -> i64 {
    i64::try_from(value).unwrap_or(i64::MAX)
}

fn slot_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<Slot> {
    Ok(Slot {
        id: row.get(0)?,
        path: row.get(1)?,
        kind: SlotKind::parse(&row.get::<_, String>(2)?),
        title: row.get(3)?,
        season: row.get::<_, Option<i64>>(4)?.map(count),
        episode: row.get::<_, Option<i64>>(5)?.map(count),
        active_candidate_id: row.get(6)?,
        created_at: row.get(7)?,
    })
}

fn candidate_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<Candidate> {
    Ok(Candidate {
        id: row.get(0)?,
        slot_id: row.get(1)?,
        rank: count(row.get(2)?),
        kind: if row.get::<_, String>(3)? == "ingested" {
            CandidateKind::Ingested
        } else {
            CandidateKind::Remembered
        },
        release_name: row.get(4)?,
        quality: row.get(5)?,
        size: row
            .get::<_, Option<i64>>(6)?
            .and_then(|v| u64::try_from(v).ok()),
        indexer: row.get(7)?,
        main_member_id: row.get(8)?,
        member_ids: Vec::new(),
        grabbed_at: row.get(9)?,
        guid: row.get(10)?,
        age_days: row.get::<_, Option<i64>>(11)?.map(count),
        demoted_at: row.get(12)?,
        demote_reason: row.get(13)?,
        created_at: row.get(14)?,
    })
}

fn tables_present(connection: &Connection) -> Result<bool> {
    let found: i64 = connection.query_row(
        "SELECT COUNT(*) FROM sqlite_master WHERE type = 'table' AND name = 'candidate_slots'",
        [],
        |row| row.get(0),
    )?;
    Ok(found > 0)
}

fn require_tables(connection: &Connection) -> Result<()> {
    if tables_present(connection)? {
        Ok(())
    } else {
        Err(CatalogError::CandidatesDisabled)
    }
}

fn load_candidate(tx: &Connection, id: i64) -> Result<Option<Candidate>> {
    let sql = format!("SELECT {CANDIDATE_COLUMNS} FROM candidates WHERE id = ?1");
    let Some(mut candidate) = tx.query_row(&sql, [id], candidate_row).optional()? else {
        return Ok(None);
    };
    candidate.member_ids = member_ids(tx, id)?;
    Ok(Some(candidate))
}

fn member_ids(connection: &Connection, candidate_id: i64) -> Result<Vec<i64>> {
    let mut statement = connection.prepare(
        "SELECT member_id FROM candidate_members WHERE candidate_id = ?1 ORDER BY member_id",
    )?;
    let ids = statement
        .query_map([candidate_id], |row| row.get(0))?
        .collect::<std::result::Result<Vec<i64>, _>>()?;
    Ok(ids)
}

/// Point the slot at its best playable candidate (lowest rank), or at none.
fn reelect(tx: &Transaction<'_>, slot_id: i64) -> Result<()> {
    let sql = format!(
        "SELECT c.id FROM candidates c WHERE c.slot_id = ?1 AND {PLAYABLE}
         ORDER BY c.rank, c.id LIMIT 1"
    );
    let next: Option<i64> = tx.query_row(&sql, [slot_id], |row| row.get(0)).optional()?;
    tx.execute(
        "UPDATE candidate_slots SET active_candidate_id = ?2 WHERE id = ?1",
        params![slot_id, next],
    )?;
    Ok(())
}

fn slot_exists(tx: &Connection, slot_id: i64) -> Result<()> {
    let found: i64 = tx.query_row(
        "SELECT COUNT(*) FROM candidate_slots WHERE id = ?1",
        [slot_id],
        |row| row.get(0),
    )?;
    if found == 0 {
        return Err(CatalogError::Candidate(format!("no slot {slot_id}")));
    }
    Ok(())
}

/// `S01E02` in a release name, for slots made from existing titles.
fn season_episode(name: &str) -> Option<(u32, u32)> {
    let bytes = name.as_bytes();
    for start in 0..bytes.len() {
        if !bytes[start].eq_ignore_ascii_case(&b's') {
            continue;
        }
        let digits = |from: usize| {
            let len = bytes[from..]
                .iter()
                .take_while(|b| b.is_ascii_digit())
                .count();
            (len > 0 && len <= 4).then(|| (name[from..from + len].parse::<u32>().ok(), len))
        };
        let Some((Some(season), slen)) = digits(start + 1) else {
            continue;
        };
        let e = start + 1 + slen;
        if bytes.get(e).is_some_and(|b| b.eq_ignore_ascii_case(&b'e'))
            && let Some((Some(episode), _)) = digits(e + 1)
        {
            return Some((season, episode));
        }
    }
    None
}

impl Catalog {
    /// Create the candidate tables if they are not there, and make a slot
    /// with one candidate of every existing ready member that has none. Call
    /// only with the `candidates.enabled` flag on. Idempotent: a restart or the
    /// flag going off and on creates nothing twice. A slot keeps its member's
    /// path and the candidate its member id, so the library sees no change.
    pub fn enable_candidates_schema(&self) -> Result<()> {
        let mut connection = self.lock()?;
        connection.execute_batch(
            "CREATE TABLE IF NOT EXISTS candidates_schema_migrations (
                version INTEGER PRIMARY KEY,
                applied_at INTEGER NOT NULL
            );",
        )?;
        let found: i64 = connection.query_row(
            "SELECT COALESCE(MAX(version), 0) FROM candidates_schema_migrations",
            [],
            |row| row.get(0),
        )?;
        for (version, sql) in CANDIDATE_MIGRATIONS
            .iter()
            .filter(|(v, _)| i64::from(*v) > found)
        {
            let tx = connection.transaction()?;
            tx.execute_batch(sql)?;
            tx.execute(
                "INSERT INTO candidates_schema_migrations (version, applied_at)
                 VALUES (?1, CAST(strftime('%s', 'now') AS INTEGER))",
                [version],
            )?;
            tx.commit()?;
        }
        adopt_existing(&mut connection)
    }

    /// Names of the candidate tables present, for tests and the status API.
    pub fn candidate_tables(&self) -> Result<Vec<String>> {
        let connection = self.lock()?;
        let mut statement = connection.prepare(
            "SELECT name FROM sqlite_master WHERE type = 'table'
               AND (name LIKE 'candidate%' OR name = 'candidates') ORDER BY name",
        )?;
        let names = statement
            .query_map([], |row| row.get::<_, String>(0))?
            .collect::<std::result::Result<Vec<_>, _>>()?;
        Ok(names)
    }

    /// Create a slot that owns `path`. It has no candidates yet.
    pub fn create_slot(
        &self,
        path: &str,
        kind: SlotKind,
        title: &str,
        season_episode: Option<(u32, u32)>,
        now: i64,
    ) -> Result<Slot> {
        let path = normalize(path)?;
        let mut connection = self.lock()?;
        require_tables(&connection)?;
        let tx = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let exists: i64 = tx.query_row(
            "SELECT (SELECT COUNT(*) FROM candidate_slots WHERE path = ?1)
                  + (SELECT COUNT(*) FROM directories WHERE path = ?1)",
            [&path],
            |row| row.get(0),
        )?;
        if exists > 0 || path == "/" {
            return Err(CatalogError::AlreadyExists(path));
        }
        let (season, episode) = season_episode.unzip();
        tx.execute(
            "INSERT INTO candidate_slots (path, kind, title, season, episode, created_at)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
            params![path, kind.as_str(), title, season, episode, now],
        )?;
        let id = tx.last_insert_rowid();
        let sql = format!("SELECT {SLOT_COLUMNS} FROM candidate_slots WHERE id = ?1");
        let slot = tx.query_row(&sql, [id], slot_row)?;
        tx.commit()?;
        Ok(slot)
    }

    /// One slot by id.
    pub fn slot(&self, slot_id: i64) -> Result<Option<Slot>> {
        let connection = self.lock()?;
        require_tables(&connection)?;
        let sql = format!("SELECT {SLOT_COLUMNS} FROM candidate_slots WHERE id = ?1");
        Ok(connection.query_row(&sql, [slot_id], slot_row).optional()?)
    }

    /// The slot that owns `path`, if any.
    pub fn slot_by_path(&self, path: &str) -> Result<Option<Slot>> {
        let path = normalize(path)?;
        let connection = self.lock()?;
        require_tables(&connection)?;
        let sql = format!("SELECT {SLOT_COLUMNS} FROM candidate_slots WHERE path = ?1");
        Ok(connection.query_row(&sql, [&path], slot_row).optional()?)
    }

    /// Add a candidate to a slot. The first playable ingested candidate of a
    /// slot with no active one becomes active. Returns the candidate id.
    pub fn add_candidate(&self, slot_id: i64, new: &NewCandidate, now: i64) -> Result<i64> {
        let mut connection = self.lock()?;
        require_tables(&connection)?;
        let tx = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
        slot_exists(&tx, slot_id)?;
        match new.kind {
            CandidateKind::Ingested => {
                let Some(main) = new.main_member_id else {
                    return Err(CatalogError::Candidate(
                        "an ingested candidate needs a main member".into(),
                    ));
                };
                for id in new.member_ids.iter().chain([&main]) {
                    let found: i64 =
                        tx.query_row("SELECT COUNT(*) FROM members WHERE id = ?1", [id], |r| {
                            r.get(0)
                        })?;
                    if found == 0 {
                        return Err(CatalogError::Candidate(format!("no member {id}")));
                    }
                }
            }
            CandidateKind::Remembered => {
                if new.main_member_id.is_some() || !new.member_ids.is_empty() {
                    return Err(CatalogError::Candidate(
                        "a remembered candidate has no members".into(),
                    ));
                }
            }
        }
        let next: i64 = tx.query_row(
            "SELECT COALESCE(MAX(rank) + 1, 0) FROM candidates WHERE slot_id = ?1",
            [slot_id],
            |row| row.get(0),
        )?;
        let rank = match new.rank {
            Some(rank) => {
                let rank = i64::from(rank).min(next);
                tx.execute(
                    "UPDATE candidates SET rank = rank + 1 WHERE slot_id = ?1 AND rank >= ?2",
                    params![slot_id, rank],
                )?;
                rank
            }
            None => next,
        };
        let kind = match new.kind {
            CandidateKind::Ingested => "ingested",
            CandidateKind::Remembered => "remembered",
        };
        tx.execute(
            "INSERT INTO candidates (slot_id, rank, kind, release_name, quality, size, indexer,
                                     main_member_id, grabbed_at, guid, age_days, created_at)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12)",
            params![
                slot_id,
                rank,
                kind,
                new.release_name,
                new.quality,
                new.size.map(to_i64),
                new.indexer,
                new.main_member_id,
                new.grabbed_at,
                new.guid,
                new.age_days,
                now
            ],
        )?;
        let id = tx.last_insert_rowid();
        let mut members = new.member_ids.clone();
        members.extend(new.main_member_id);
        members.sort_unstable();
        members.dedup();
        for member in members {
            tx.execute(
                "INSERT INTO candidate_members (candidate_id, member_id) VALUES (?1, ?2)",
                params![id, member],
            )?;
        }
        let has_active: bool = tx.query_row(
            "SELECT active_candidate_id IS NOT NULL FROM candidate_slots WHERE id = ?1",
            [slot_id],
            |row| row.get(0),
        )?;
        if !has_active {
            reelect(&tx, slot_id)?;
        }
        tx.commit()?;
        Ok(id)
    }

    /// The slot's candidates, best first: by rank, then by id. The order is
    /// the stored one; nothing re-ranks on read.
    pub fn list_candidates(&self, slot_id: i64) -> Result<Vec<Candidate>> {
        let connection = self.lock()?;
        require_tables(&connection)?;
        let sql = format!(
            "SELECT {CANDIDATE_COLUMNS} FROM candidates WHERE slot_id = ?1 ORDER BY rank, id"
        );
        let mut statement = connection.prepare(&sql)?;
        let mut rows = statement
            .query_map([slot_id], candidate_row)?
            .collect::<std::result::Result<Vec<_>, _>>()?;
        for candidate in &mut rows {
            candidate.member_ids = member_ids(&connection, candidate.id)?;
        }
        Ok(rows)
    }

    /// Make `candidate_id` the slot's one active candidate. It must be an
    /// ingested, not demoted candidate of that slot. One statement in one
    /// transaction: a reader sees the old active candidate or the new one.
    pub fn set_active_candidate(&self, slot_id: i64, candidate_id: i64) -> Result<()> {
        let mut connection = self.lock()?;
        require_tables(&connection)?;
        let tx = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
        slot_exists(&tx, slot_id)?;
        let candidate = load_candidate(&tx, candidate_id)?
            .filter(|c| c.slot_id == slot_id)
            .ok_or_else(|| {
                CatalogError::Candidate(format!("no candidate {candidate_id} in slot {slot_id}"))
            })?;
        if candidate.kind != CandidateKind::Ingested {
            return Err(CatalogError::Candidate(
                "a remembered candidate cannot be active".into(),
            ));
        }
        if candidate.is_demoted() {
            return Err(CatalogError::Candidate(
                "a demoted candidate cannot be active".into(),
            ));
        }
        tx.execute(
            "UPDATE candidate_slots SET active_candidate_id = ?2 WHERE id = ?1",
            params![slot_id, candidate_id],
        )?;
        tx.commit()?;
        Ok(())
    }

    /// Demote a candidate with a reason: it moves to the bottom of the ranking
    /// and can no longer be active. If it was the active one, the slot moves
    /// to its best remaining playable candidate in the same transaction, or to
    /// none when there is none.
    pub fn demote_candidate(&self, candidate_id: i64, reason: &str, now: i64) -> Result<()> {
        if reason.trim().is_empty() {
            return Err(CatalogError::Candidate("a demotion needs a reason".into()));
        }
        let mut connection = self.lock()?;
        require_tables(&connection)?;
        let tx = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let candidate = load_candidate(&tx, candidate_id)?
            .ok_or_else(|| CatalogError::Candidate(format!("no candidate {candidate_id}")))?;
        let bottom: i64 = tx.query_row(
            "SELECT COALESCE(MAX(rank) + 1, 0) FROM candidates WHERE slot_id = ?1",
            [candidate.slot_id],
            |row| row.get(0),
        )?;
        tx.execute(
            "UPDATE candidates SET demoted_at = ?2, demote_reason = ?3, rank = ?4 WHERE id = ?1",
            params![candidate_id, now, reason, bottom],
        )?;
        reelect_if_active(&tx, candidate.slot_id, candidate_id)?;
        tx.commit()?;
        Ok(())
    }

    /// Remove a candidate. If it was active, the slot moves on as for a
    /// demotion. The release's members stay in the catalogue.
    pub fn remove_candidate(&self, candidate_id: i64) -> Result<()> {
        let mut connection = self.lock()?;
        require_tables(&connection)?;
        let tx = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let candidate = load_candidate(&tx, candidate_id)?
            .ok_or_else(|| CatalogError::Candidate(format!("no candidate {candidate_id}")))?;
        tx.execute(
            "UPDATE candidate_slots SET active_candidate_id = NULL
             WHERE id = ?1 AND active_candidate_id = ?2",
            params![candidate.slot_id, candidate_id],
        )?;
        tx.execute("DELETE FROM candidates WHERE id = ?1", [candidate_id])?;
        reelect_if_inactive(&tx, candidate.slot_id)?;
        tx.commit()?;
        Ok(())
    }

    /// The member `path` resolves to. With candidate tables present and a slot
    /// at `path`, that is the active candidate's main member, and a slot with
    /// no playable candidate is [`CatalogError::NotFound`], the error a path
    /// whose member is not servable gets today. Otherwise (flag never on, or
    /// no slot there) it is [`Catalog::member`], unchanged.
    pub fn resolve_path(&self, path: &str) -> Result<Option<Member>> {
        let path = normalize(path)?;
        let connection = self.lock()?;
        if tables_present(&connection)? {
            let slot: Option<Option<i64>> = connection
                .query_row(
                    "SELECT active_candidate_id FROM candidate_slots WHERE path = ?1",
                    [&path],
                    |row| row.get(0),
                )
                .optional()?;
            if let Some(active) = slot {
                let sql = format!(
                    "SELECT {} FROM members WHERE id = (
                         SELECT c.main_member_id FROM candidates c
                         WHERE c.id = ?1 AND {PLAYABLE})",
                    MEMBER_COLUMNS
                );
                let row = match active {
                    Some(id) => connection.query_row(&sql, [id], raw_member).optional()?,
                    None => None,
                };
                return match row {
                    Some(raw) => build_member(raw).map(Some),
                    None => Err(CatalogError::NotFound(path)),
                };
            }
        }
        let sql = format!("SELECT {MEMBER_COLUMNS} FROM members WHERE path = ?1");
        let row = connection.query_row(&sql, [&path], raw_member).optional()?;
        row.map(build_member).transpose()
    }
}

fn reelect_if_active(tx: &Transaction<'_>, slot_id: i64, candidate_id: i64) -> Result<()> {
    let active: Option<i64> = tx.query_row(
        "SELECT active_candidate_id FROM candidate_slots WHERE id = ?1",
        [slot_id],
        |row| row.get(0),
    )?;
    if active == Some(candidate_id) {
        reelect(tx, slot_id)?;
    }
    Ok(())
}

fn reelect_if_inactive(tx: &Transaction<'_>, slot_id: i64) -> Result<()> {
    let active: Option<i64> = tx.query_row(
        "SELECT active_candidate_id FROM candidate_slots WHERE id = ?1",
        [slot_id],
        |row| row.get(0),
    )?;
    if active.is_none() {
        reelect(tx, slot_id)?;
    }
    Ok(())
}

/// One slot, with one ingested candidate, for every ready member that is not
/// already a candidate's main member. The slot takes the member's path and the
/// candidate its id, so neither changes. The candidate's members are the whole
/// release (the nzo), else the member alone.
/// A ready member: id, path, nzo id, release name, size.
type Existing = (i64, String, Option<String>, Option<String>, i64);

fn adopt_existing(connection: &mut Connection) -> Result<()> {
    let tx = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
    let members: Vec<Existing> = {
        let mut statement = tx.prepare(
            "SELECT id, path, sab_nzo_id, release_name, size FROM members
             WHERE state = 'ready'
               AND id NOT IN (SELECT main_member_id FROM candidates
                              WHERE main_member_id IS NOT NULL)
               AND path NOT IN (SELECT path FROM candidate_slots)
             ORDER BY id",
        )?;
        statement
            .query_map([], |r| {
                Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?))
            })?
            .collect::<std::result::Result<_, _>>()?
    };
    for (id, path, nzo, release, size) in members {
        let release = release
            .filter(|name| !name.is_empty())
            .unwrap_or_else(|| crate::model::release_dir_name(&path));
        let (kind, season, episode) = match season_episode(&release) {
            Some((s, e)) => ("episode", Some(s), Some(e)),
            None => ("movie", None, None),
        };
        tx.execute(
            "INSERT INTO candidate_slots (path, kind, title, season, episode, created_at)
             VALUES (?1, ?2, ?3, ?4, ?5, CAST(strftime('%s', 'now') AS INTEGER))",
            params![path, kind, release, season, episode],
        )?;
        let slot = tx.last_insert_rowid();
        tx.execute(
            "INSERT INTO candidates (slot_id, rank, kind, release_name, size, main_member_id,
                                     grabbed_at, created_at)
             VALUES (?1, 0, 'ingested', ?2, ?3, ?4, NULL,
                     CAST(strftime('%s', 'now') AS INTEGER))",
            params![slot, release, size, id],
        )?;
        let candidate = tx.last_insert_rowid();
        tx.execute(
            "INSERT OR IGNORE INTO candidate_members (candidate_id, member_id)
             SELECT ?1, id FROM members WHERE sab_nzo_id = ?2 AND ?2 IS NOT NULL
             UNION SELECT ?1, ?3",
            params![candidate, nzo, id],
        )?;
        tx.execute(
            "UPDATE candidate_slots SET active_candidate_id = ?2 WHERE id = ?1",
            params![slot, candidate],
        )?;
    }
    tx.commit()?;
    Ok(())
}
