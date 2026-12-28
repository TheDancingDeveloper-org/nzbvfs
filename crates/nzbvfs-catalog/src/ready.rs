//! The ready tree (WI-5512, ED-1): slots bound by nzbvault's Ready API.
//!
//! A slot is one playable title (a movie, or one episode) bound to one NZB
//! and one member of it. The tree is slot -> nzb sha -> member: an opened NZB
//! (`ready_nzbs`) carries the layout, so every slot on it, and every restart,
//! serves it without NNTP. Paths are relative to the ready root, which
//! nzbvfs-http mounts at `/ready`. This namespace never mixes with the SAB
//! `members` rows: SAB history, the auditor and the library sync never see it.
//!
//! A bind replaces a slot's row in one transaction, so a reader sees either
//! the old binding or the new one, never a half. Keeping an *open* reader on
//! the old member until it closes is the server's job (it holds the old
//! member), not the catalogue's.

use std::collections::BTreeMap;

use nzbvfs_engine::Layout;
use rusqlite::types::ValueRef;
use rusqlite::{Connection, OptionalExtension, Row, TransactionBehavior, params};

use crate::catalog::Catalog;
use crate::error::{CatalogError, Result, is_unique_violation};
use crate::model::{DirEntry, EntryKind, Stat};
use crate::packed::{pack, unpack, unpack_text};
use crate::path::{ancestors, name, normalize, parent, within};

/// The top-level directories the ready tree always shows, even empty, as
/// Ether's `/ready` did.
pub const READY_ROOTS: [&str; 2] = ["/Movies", "/TV"];

/// One slot's binding: where it sits in the tree and which member serves it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ReadyBinding {
    /// nzbvault's slot id.
    pub slot: String,
    /// The path under the ready root, e.g. `/Movies/Heat (1995)/Heat (1995).mkv`.
    pub path: String,
    /// The title the top directory belongs to (`Movies/<dir>` or `TV/<dir>`).
    pub title_key: String,
    pub release_id: String,
    pub nzb_sha256: String,
    pub member_index: u32,
    /// The member's exact size, from the layout.
    pub size: u64,
    pub mtime: i64,
    pub binding_rev: i64,
}

/// An opened NZB, stored once and shared by every slot bound to it.
#[derive(Clone, Copy, Debug)]
pub struct ReadyNzb<'a> {
    pub sha256: &'a str,
    pub nzb_blob: &'a [u8],
    pub layout: &'a Layout,
    pub release_name: &'a str,
}

/// A bound file with what a reader needs to reopen its member.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ReadyFile {
    pub binding: ReadyBinding,
    pub nzb_blob: Vec<u8>,
    pub layout_json: String,
    pub release_name: String,
}

impl ReadyFile {
    /// The engine cache key for this file's NZB. Keyed by the sha, so a
    /// rebind to another NZB never reuses the old release, and two slots on
    /// one NZB share one open release.
    pub fn engine_release_id(&self) -> String {
        ready_release_id(&self.binding.nzb_sha256)
    }

    pub fn layout(&self) -> Result<Layout> {
        Layout::from_json(&self.layout_json).map_err(CatalogError::from)
    }
}

/// The engine release id the ready tree uses for an NZB.
pub fn ready_release_id(sha256: &str) -> String {
    format!("ready:{sha256}")
}

/// A binding that could not be published, remembered so it is not re-opened.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ReadyFailure {
    pub slot: String,
    pub nzb_sha256: String,
    pub binding_rev: i64,
    pub error: String,
    pub failed_at: i64,
    /// A transient failure, to be retried from `item_json`.
    pub retry: bool,
    /// The upstream item, kept for a retry.
    pub item_json: Option<String>,
}

const SLOT_COLUMNS: &str =
    "slot, path, title_key, release_id, nzb_sha256, member_index, size, mtime, binding_rev";

fn binding_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<(ReadyBinding, i64, i64)> {
    Ok((
        ReadyBinding {
            slot: row.get(0)?,
            path: row.get(1)?,
            title_key: row.get(2)?,
            release_id: row.get(3)?,
            nzb_sha256: row.get(4)?,
            member_index: 0,
            size: 0,
            mtime: row.get(7)?,
            binding_rev: row.get(8)?,
        },
        row.get(5)?,
        row.get(6)?,
    ))
}

/// A release offered for a title (WI-5816): every healthy release of a
/// title is kept, the best one is bound and the rest wait as standbys.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ReadyCandidate {
    /// The upstream slot (for nzb-explorer, the release id).
    pub slot: String,
    /// The title, e.g. `movie:tmdb:949` or `tv:tvdb:73244`.
    pub title_key: String,
    /// `S01E02` for an episode, empty for a movie.
    pub episode: String,
    /// The upstream item.
    pub item_json: String,
    pub updated_at: i64,
}

const CANDIDATE_COLUMNS: &str = "slot, title_key, episode, item_json, updated_at";

fn candidate_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<ReadyCandidate> {
    Ok(ReadyCandidate {
        slot: row.get(0)?,
        title_key: row.get(1)?,
        episode: row.get(2)?,
        item_json: row.get(3)?,
        updated_at: row.get(4)?,
    })
}

const FAILURE_COLUMNS: &str = "slot, nzb_sha256, binding_rev, error, failed_at, retry, item_json";

fn failure_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<ReadyFailure> {
    Ok(ReadyFailure {
        slot: row.get(0)?,
        nzb_sha256: row.get(1)?,
        binding_rev: row.get(2)?,
        error: row.get(3)?,
        failed_at: row.get(4)?,
        retry: row.get(5)?,
        item_json: row.get(6)?,
    })
}

fn finish_binding((mut binding, index, size): (ReadyBinding, i64, i64)) -> Result<ReadyBinding> {
    binding.member_index = u32::try_from(index)
        .map_err(|_| CatalogError::Corrupt(format!("bad member index for {:?}", binding.slot)))?;
    binding.size = u64::try_from(size)
        .map_err(|_| CatalogError::Corrupt(format!("negative size for {:?}", binding.slot)))?;
    Ok(binding)
}

/// A stored value as bytes, whether the column holds TEXT (a legacy plain
/// layout) or a BLOB (a packed value).
fn stored_bytes(row: &Row<'_>, index: usize) -> rusqlite::Result<Vec<u8>> {
    match row.get_ref(index)? {
        ValueRef::Text(bytes) | ValueRef::Blob(bytes) => Ok(bytes.to_vec()),
        other => Err(rusqlite::Error::InvalidColumnType(
            index,
            "stored ready value".into(),
            other.data_type(),
        )),
    }
}

impl Catalog {
    /// The layout and release name of an NZB already opened for the ready
    /// tree, so a bind (or a restart) needs no NNTP to reuse it.
    pub fn ready_nzb_layout(&self, sha256: &str) -> Result<Option<(Layout, String)>> {
        let connection = self.lock()?;
        let row: Option<(Vec<u8>, String)> = connection
            .query_row(
                "SELECT layout_json, release_name FROM ready_nzbs WHERE sha256 = ?1",
                [sha256],
                |row| Ok((stored_bytes(row, 0)?, row.get(1)?)),
            )
            .optional()?;
        row.map(|(stored, name)| Ok((Layout::from_json(&unpack_text(&stored)?)?, name)))
            .transpose()
    }

    /// Bind (or rebind) a slot in one transaction. `nzb` stores the opened
    /// NZB when it is new; it may be `None` when the sha is already stored.
    /// The member's size must equal the layout's, so the tree only ever
    /// advertises the exact size a read returns. A path another slot owns is
    /// [`CatalogError::AlreadyExists`]; nothing changes then.
    pub fn ready_bind(&self, binding: &ReadyBinding, nzb: Option<ReadyNzb<'_>>) -> Result<()> {
        self.ready_bind_replacing(binding, nzb, &[])
    }

    /// [`Catalog::ready_bind`], removing the `replace` slots in the same
    /// transaction (WI-5816): a title's path moves from one release to
    /// another, or duplicate bindings of one title collapse, with no moment
    /// where a reader sees neither. Nothing changes when the bind fails.
    pub fn ready_bind_replacing(
        &self,
        binding: &ReadyBinding,
        nzb: Option<ReadyNzb<'_>>,
        replace: &[String],
    ) -> Result<()> {
        let path = normalize(&binding.path)?;
        if path == "/" || READY_ROOTS.contains(&path.as_str()) {
            return Err(CatalogError::InvalidPath(format!(
                "{path:?} cannot be a ready file"
            )));
        }
        if binding.slot.is_empty() || binding.nzb_sha256.is_empty() {
            return Err(CatalogError::InvalidPath(
                "a ready binding needs a slot and an NZB sha".into(),
            ));
        }
        if let Some(nzb) = nzb
            && nzb.sha256 != binding.nzb_sha256
        {
            return Err(CatalogError::Corrupt(format!(
                "binding for {:?} names NZB {} but carries {}",
                binding.slot, binding.nzb_sha256, nzb.sha256
            )));
        }
        let size = i64::try_from(binding.size)
            .map_err(|_| CatalogError::InvalidPath("size does not fit sqlite".into()))?;
        // Stored packed (WI-5868): both are large and repetitive.
        let new_packed = nzb
            .map(|nzb| {
                let json = nzb.layout.to_json().map_err(CatalogError::from)?;
                Ok::<_, CatalogError>((pack(nzb.nzb_blob)?, pack(json.as_bytes())?))
            })
            .transpose()?;

        let mut connection = self.lock()?;
        let tx = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
        if let (Some(nzb), Some((blob, json))) = (nzb, new_packed.as_ref()) {
            tx.execute(
                "INSERT INTO ready_nzbs (sha256, nzb_blob, layout_json, release_name, opened_at)
                 VALUES (?1, ?2, ?3, ?4, ?5)
                 ON CONFLICT(sha256) DO UPDATE SET
                     nzb_blob = excluded.nzb_blob, layout_json = excluded.layout_json,
                     release_name = excluded.release_name",
                params![nzb.sha256, blob, json, nzb.release_name, binding.mtime],
            )?;
        }
        let json: Option<Vec<u8>> = tx
            .query_row(
                "SELECT layout_json FROM ready_nzbs WHERE sha256 = ?1",
                [&binding.nzb_sha256],
                |row| stored_bytes(row, 0),
            )
            .optional()?;
        let Some(json) = json else {
            return Err(CatalogError::NotFound(format!(
                "ready NZB {}",
                binding.nzb_sha256
            )));
        };
        let layout = Layout::from_json(&unpack_text(&json)?)?;
        let member = layout
            .members
            .get(binding.member_index as usize)
            .ok_or_else(|| {
                CatalogError::Corrupt(format!(
                    "NZB {} has no member {}",
                    binding.nzb_sha256, binding.member_index
                ))
            })?;
        if member.size != binding.size {
            return Err(CatalogError::Corrupt(format!(
                "slot {:?}: size {} differs from the layout's {}",
                binding.slot, binding.size, member.size
            )));
        }
        for slot in replace.iter().filter(|slot| **slot != binding.slot) {
            tx.execute("DELETE FROM ready_slots WHERE slot = ?1", [slot])?;
        }
        check_ready_destination(&tx, &path, &binding.slot)?;
        let mtime = stable_mtime(&tx, &path, binding, size)?;
        let written = tx.execute(
            "INSERT INTO ready_slots
                 (slot, path, title_key, release_id, nzb_sha256, member_index, size, mtime, binding_rev)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9)
             ON CONFLICT(slot) DO UPDATE SET
                 path = excluded.path, title_key = excluded.title_key,
                 release_id = excluded.release_id, nzb_sha256 = excluded.nzb_sha256,
                 member_index = excluded.member_index, size = excluded.size,
                 mtime = excluded.mtime, binding_rev = excluded.binding_rev",
            params![
                binding.slot,
                path,
                binding.title_key,
                binding.release_id,
                binding.nzb_sha256,
                i64::from(binding.member_index),
                size,
                mtime,
                binding.binding_rev,
            ],
        );
        match written {
            Ok(_) => {}
            Err(error) if is_unique_violation(&error) => {
                return Err(CatalogError::AlreadyExists(path));
            }
            Err(error) => return Err(error.into()),
        }
        remember_title_dir(&tx, &binding.title_key, &path)?;
        tx.execute(
            "DELETE FROM ready_failures WHERE slot = ?1",
            [&binding.slot],
        )?;
        tx.commit()?;
        Ok(())
    }

    /// Remove a slot. Returns whether it was bound. A remembered failure for
    /// the slot is forgotten. Its NZB stays until
    /// [`Catalog::ready_collect_nzbs`], so a slot bound to it later in the
    /// same pass reuses it without NNTP.
    pub fn ready_unbind(&self, slot: &str) -> Result<bool> {
        let mut connection = self.lock()?;
        let tx = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let removed = tx.execute("DELETE FROM ready_slots WHERE slot = ?1", [slot])?;
        tx.execute("DELETE FROM ready_failures WHERE slot = ?1", [slot])?;
        tx.commit()?;
        Ok(removed > 0)
    }

    /// Pack up to `limit` stored NZBs that are still plain (WI-5868), the
    /// ones after `after` in row order. Returns the rows rewritten and the
    /// row id to continue from, or `None` when no plain row is left past
    /// `after`. Each row is its own transaction and the lock is held for one
    /// batch only, so serving goes on between batches. A row a concurrent
    /// bind already packed is left as it is.
    ///
    /// SQLite keeps the freed pages for reuse; the file shrinks only on a
    /// `VACUUM`, which is an operator's step.
    pub fn ready_pack_batch(&self, after: i64, limit: usize) -> Result<Option<(usize, i64)>> {
        let limit = i64::try_from(limit.max(1)).unwrap_or(i64::MAX);
        let connection = self.lock()?;
        // `typeof` reads the record header, not the value: a packed layout
        // is a BLOB, a plain one TEXT.
        let rows: Vec<(i64, String, Vec<u8>, Vec<u8>)> = {
            let mut statement = connection.prepare(
                "SELECT rowid, sha256, nzb_blob, layout_json FROM ready_nzbs
                 WHERE rowid > ?1 AND typeof(layout_json) = 'text'
                 ORDER BY rowid LIMIT ?2",
            )?;
            let mapped = statement.query_map(params![after, limit], |row| {
                Ok((
                    row.get(0)?,
                    row.get(1)?,
                    stored_bytes(row, 2)?,
                    stored_bytes(row, 3)?,
                ))
            })?;
            let collected: std::result::Result<Vec<_>, _> = mapped.collect();
            collected?
        };
        drop(connection);
        let Some(last) = rows.last().map(|row| row.0) else {
            return Ok(None);
        };
        let mut packed = 0;
        for (_, sha, blob, json) in rows {
            // Compress with the lock released: serving waits for the writes only.
            let (blob, json) = (pack(&blob)?, pack(&json)?);
            let mut connection = self.lock()?;
            let tx = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
            packed += tx.execute(
                "UPDATE ready_nzbs SET nzb_blob = ?2, layout_json = ?3
                 WHERE sha256 = ?1 AND typeof(layout_json) = 'text'",
                params![sha, blob, json],
            )?;
            tx.commit()?;
        }
        Ok(Some((packed, last)))
    }

    /// Delete every stored NZB no slot is bound to. Returns how many went.
    pub fn ready_collect_nzbs(&self) -> Result<usize> {
        let connection = self.lock()?;
        Ok(connection.execute(
            "DELETE FROM ready_nzbs
             WHERE NOT EXISTS (SELECT 1 FROM ready_slots s WHERE s.nzb_sha256 = ready_nzbs.sha256)",
            [],
        )?)
    }

    /// One slot's binding.
    pub fn ready_slot(&self, slot: &str) -> Result<Option<ReadyBinding>> {
        let connection = self.lock()?;
        let sql = format!("SELECT {SLOT_COLUMNS} FROM ready_slots WHERE slot = ?1");
        let row = connection.query_row(&sql, [slot], binding_row).optional()?;
        row.map(finish_binding).transpose()
    }

    /// Every bound slot, in slot order.
    pub fn ready_slots(&self) -> Result<Vec<ReadyBinding>> {
        let connection = self.lock()?;
        let sql = format!("SELECT {SLOT_COLUMNS} FROM ready_slots ORDER BY slot");
        let mut statement = connection.prepare(&sql)?;
        let rows = statement.query_map([], binding_row)?;
        rows.map(|row| finish_binding(row?)).collect()
    }

    /// Whether a slot of another title already owns `dir` (compared without
    /// case, as a case-insensitive client sees it) or anything under it.
    pub fn ready_dir_owned_by_other(&self, dir: &str, title_key: &str) -> Result<bool> {
        self.ready_dir_owned_by_other_except(dir, title_key, &[])
    }

    /// [`Catalog::ready_dir_owned_by_other`], ignoring the `except` slots
    /// (the bindings a bind is about to replace).
    pub fn ready_dir_owned_by_other_except(
        &self,
        dir: &str,
        title_key: &str,
        except: &[String],
    ) -> Result<bool> {
        Ok(self
            .ready_dir_owner_except(dir, title_key, except)?
            .is_some())
    }

    /// The title key of a slot of another title that owns `dir`, if any
    /// ([`Catalog::ready_dir_owned_by_other_except`] says whether).
    pub fn ready_dir_owner_except(
        &self,
        dir: &str,
        title_key: &str,
        except: &[String],
    ) -> Result<Option<String>> {
        let dir = normalize(dir)?.to_lowercase();
        let connection = self.lock()?;
        let mut statement =
            connection.prepare("SELECT slot, path, title_key FROM ready_slots ORDER BY slot")?;
        let mut rows = statement.query([])?;
        while let Some(row) = rows.next()? {
            let slot: String = row.get(0)?;
            let path: String = row.get(1)?;
            let owner: String = row.get(2)?;
            if owner != title_key && !except.contains(&slot) && within(&path.to_lowercase(), &dir) {
                return Ok(Some(owner));
            }
        }
        Ok(None)
    }

    /// The top directory (`/Movies/<dir>` or `/TV/<show>`) a title is already
    /// published in, if it is (GH-169): the (shortest) directory of the
    /// `prefer` slots bound for it, else the one holding most of its bindings (the
    /// shortest name on a tie), so a title keeps its folder.
    pub fn ready_title_dir(&self, title_key: &str, prefer: &[String]) -> Result<Option<String>> {
        let connection = self.lock()?;
        let mut statement = connection
            .prepare("SELECT slot, path FROM ready_slots WHERE title_key = ?1 ORDER BY slot")?;
        let rows = statement.query_map([title_key], |row| {
            Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
        })?;
        let mut counts: BTreeMap<String, usize> = BTreeMap::new();
        let mut preferred: Vec<String> = Vec::new();
        for row in rows {
            let (slot, path) = row?;
            let mut parts = path.trim_start_matches('/').splitn(3, '/');
            let (Some(root), Some(dir), Some(_)) = (parts.next(), parts.next(), parts.next())
            else {
                continue;
            };
            let top = format!("/{root}/{dir}");
            if prefer.contains(&slot) {
                preferred.push(top.clone());
            }
            *counts.entry(top).or_default() += 1;
        }
        let shortest = preferred
            .into_iter()
            .min_by(|a, b| a.len().cmp(&b.len()).then_with(|| a.cmp(b)));
        Ok(shortest.or_else(|| {
            counts
                .into_iter()
                .max_by(|a, b| a.1.cmp(&b.1).then_with(|| b.0.len().cmp(&a.0.len())))
                .map(|(dir, _)| dir)
        }))
    }

    /// Remember that a binding could not be published.
    pub fn ready_record_failure(&self, failure: &ReadyFailure) -> Result<()> {
        let connection = self.lock()?;
        connection.execute(
            "INSERT INTO ready_failures
                 (slot, nzb_sha256, binding_rev, error, failed_at, retry, item_json)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)
             ON CONFLICT(slot) DO UPDATE SET nzb_sha256 = excluded.nzb_sha256,
                 binding_rev = excluded.binding_rev, error = excluded.error,
                 failed_at = excluded.failed_at, retry = excluded.retry,
                 item_json = excluded.item_json",
            params![
                failure.slot,
                failure.nzb_sha256,
                failure.binding_rev,
                failure.error,
                failure.failed_at,
                failure.retry,
                failure.item_json,
            ],
        )?;
        Ok(())
    }

    /// The remembered failure for a slot, if any.
    pub fn ready_failure(&self, slot: &str) -> Result<Option<ReadyFailure>> {
        let connection = self.lock()?;
        let row = connection
            .query_row(
                &format!("SELECT {FAILURE_COLUMNS} FROM ready_failures WHERE slot = ?1"),
                [slot],
                failure_row,
            )
            .optional()?;
        Ok(row)
    }

    /// Every remembered failure, in slot order.
    pub fn ready_failures(&self) -> Result<Vec<ReadyFailure>> {
        let connection = self.lock()?;
        let mut statement = connection.prepare(&format!(
            "SELECT {FAILURE_COLUMNS} FROM ready_failures ORDER BY slot"
        ))?;
        let rows = statement.query_map([], failure_row)?;
        Ok(rows.collect::<std::result::Result<_, _>>()?)
    }

    /// Forget a failure (the slot was unbound upstream).
    pub fn ready_forget_failure(&self, slot: &str) -> Result<()> {
        let connection = self.lock()?;
        connection.execute("DELETE FROM ready_failures WHERE slot = ?1", [slot])?;
        Ok(())
    }

    /// The last applied `/ready/changes` sequence, or `None` before the first
    /// full sync has completed.
    pub fn ready_seq(&self) -> Result<Option<i64>> {
        let connection = self.lock()?;
        Ok(connection
            .query_row("SELECT seq FROM ready_sync WHERE id = 1", [], |row| {
                row.get(0)
            })
            .optional()?)
    }

    /// Store the applied sequence.
    pub fn set_ready_seq(&self, seq: i64, at: i64) -> Result<()> {
        let connection = self.lock()?;
        connection.execute(
            "INSERT INTO ready_sync (id, seq, updated_at) VALUES (1, ?1, ?2)
             ON CONFLICT(id) DO UPDATE SET seq = excluded.seq, updated_at = excluded.updated_at",
            params![seq, at],
        )?;
        Ok(())
    }

    /// Forget the sequence, so the next sync is a full one.
    pub fn clear_ready_seq(&self) -> Result<()> {
        let connection = self.lock()?;
        connection.execute("DELETE FROM ready_sync", [])?;
        Ok(())
    }

    /// Store (or update) a release offered for a title.
    pub fn ready_put_candidate(&self, candidate: &ReadyCandidate) -> Result<()> {
        let connection = self.lock()?;
        connection.execute(
            "INSERT INTO ready_candidates (slot, title_key, episode, item_json, updated_at)
             VALUES (?1, ?2, ?3, ?4, ?5)
             ON CONFLICT(slot) DO UPDATE SET title_key = excluded.title_key,
                 episode = excluded.episode, item_json = excluded.item_json,
                 updated_at = excluded.updated_at",
            params![
                candidate.slot,
                candidate.title_key,
                candidate.episode,
                candidate.item_json,
                candidate.updated_at
            ],
        )?;
        Ok(())
    }

    /// One stored candidate.
    pub fn ready_candidate(&self, slot: &str) -> Result<Option<ReadyCandidate>> {
        let connection = self.lock()?;
        let sql = format!("SELECT {CANDIDATE_COLUMNS} FROM ready_candidates WHERE slot = ?1");
        Ok(connection
            .query_row(&sql, [slot], candidate_row)
            .optional()?)
    }

    /// Forget a candidate; returns what was stored.
    pub fn ready_remove_candidate(&self, slot: &str) -> Result<Option<ReadyCandidate>> {
        let found = self.ready_candidate(slot)?;
        if found.is_some() {
            let connection = self.lock()?;
            connection.execute("DELETE FROM ready_candidates WHERE slot = ?1", [slot])?;
        }
        Ok(found)
    }

    /// The candidates of one title (and episode), in slot order.
    pub fn ready_title_candidates(
        &self,
        title_key: &str,
        episode: &str,
    ) -> Result<Vec<ReadyCandidate>> {
        let connection = self.lock()?;
        let sql = format!(
            "SELECT {CANDIDATE_COLUMNS} FROM ready_candidates
             WHERE title_key = ?1 AND episode = ?2 ORDER BY slot"
        );
        let mut statement = connection.prepare(&sql)?;
        let rows = statement.query_map([title_key, episode], candidate_row)?;
        Ok(rows.collect::<std::result::Result<_, _>>()?)
    }

    /// Every candidate, in slot order.
    pub fn ready_candidates(&self) -> Result<Vec<ReadyCandidate>> {
        let connection = self.lock()?;
        let sql = format!("SELECT {CANDIDATE_COLUMNS} FROM ready_candidates ORDER BY slot");
        let mut statement = connection.prepare(&sql)?;
        let rows = statement.query_map([], candidate_row)?;
        Ok(rows.collect::<std::result::Result<_, _>>()?)
    }

    /// Move every candidate of title `from` to title `to` (the feed linked
    /// two ids). Returns the episodes moved, each once.
    pub fn ready_rekey_candidates(&self, from: &str, to: &str) -> Result<Vec<String>> {
        let mut connection = self.lock()?;
        let tx = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let episodes: Vec<String> = {
            let mut statement = tx.prepare(
                "SELECT DISTINCT episode FROM ready_candidates WHERE title_key = ?1 ORDER BY episode",
            )?;
            let rows = statement.query_map([from], |row| row.get(0))?;
            rows.collect::<std::result::Result<_, _>>()?
        };
        tx.execute(
            "UPDATE ready_candidates SET title_key = ?2 WHERE title_key = ?1",
            [from, to],
        )?;
        tx.commit()?;
        Ok(episodes)
    }

    /// Move every binding of title `from` to title `to` (paths unchanged), so
    /// a title whose key changed (a learned id link, or bindings an older
    /// syncer keyed differently) still owns its own directory. Returns how
    /// many bindings moved.
    pub fn ready_rekey_bindings(&self, from: &str, to: &str) -> Result<usize> {
        if from == to {
            return Ok(0);
        }
        let mut connection = self.lock()?;
        let tx = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
        // The remembered folder follows (GH-169). Where both keys have one,
        // `to` keeps its own unless only `from`'s is still published.
        tx.execute(
            "INSERT INTO ready_title_dirs (title_key, dir)
             SELECT ?2, dir FROM ready_title_dirs WHERE title_key = ?1
             ON CONFLICT(title_key) DO UPDATE SET dir = excluded.dir
             WHERE EXISTS (SELECT 1 FROM ready_slots WHERE title_key = ?1)
               AND NOT EXISTS (SELECT 1 FROM ready_slots WHERE title_key = ?2)",
            [from, to],
        )?;
        tx.execute("DELETE FROM ready_title_dirs WHERE title_key = ?1", [from])?;
        let moved = tx.execute(
            "UPDATE ready_slots SET title_key = ?2 WHERE title_key = ?1",
            [from, to],
        )?;
        tx.commit()?;
        Ok(moved)
    }

    /// The top directory (`/Movies/<dir>`, `/TV/<show>`) a title was last
    /// published under, whether or not anything is bound there now (GH-169).
    pub fn ready_remembered_dir(&self, title_key: &str) -> Result<Option<String>> {
        let connection = self.lock()?;
        Ok(connection
            .query_row(
                "SELECT dir FROM ready_title_dirs WHERE title_key = ?1",
                [title_key],
                |row| row.get(0),
            )
            .optional()?)
    }

    /// Record that `alias` (e.g. `imdb:tt0113277`) names the same `media`
    /// title as `canonical` (e.g. `tmdb:949`). Returns whether that is new.
    pub fn ready_link_id(&self, media: &str, alias: &str, canonical: &str) -> Result<bool> {
        let connection = self.lock()?;
        let known: Option<String> = connection
            .query_row(
                "SELECT canonical FROM ready_id_links WHERE media = ?1 AND alias = ?2",
                [media, alias],
                |row| row.get(0),
            )
            .optional()?;
        if known.as_deref() == Some(canonical) {
            return Ok(false);
        }
        connection.execute(
            "INSERT INTO ready_id_links (media, alias, canonical) VALUES (?1, ?2, ?3)
             ON CONFLICT(media, alias) DO UPDATE SET canonical = excluded.canonical",
            [media, alias, canonical],
        )?;
        Ok(true)
    }

    /// Every id link, as `(media, alias, canonical)`.
    pub fn ready_id_links(&self) -> Result<Vec<(String, String, String)>> {
        let connection = self.lock()?;
        let mut statement =
            connection.prepare("SELECT media, alias, canonical FROM ready_id_links")?;
        let rows = statement.query_map([], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)))?;
        Ok(rows.collect::<std::result::Result<_, _>>()?)
    }

    /// Stat a path of the ready tree (relative to its root).
    pub fn ready_stat(&self, path: &str) -> Result<Option<Stat>> {
        let path = normalize(path)?;
        let connection = self.lock()?;
        let namespace = ready_namespace(&connection)?;
        if let Some(file) = namespace.files.get(&path) {
            return Ok(Some(file.clone()));
        }
        Ok(namespace.dirs.get(&path).map(|mtime| Stat {
            path: path.clone(),
            kind: EntryKind::Dir,
            size: 0,
            mtime: *mtime,
        }))
    }

    /// List a directory of the ready tree, sorted by name. `None` for an
    /// absent path or a file.
    pub fn ready_list_dir(&self, path: &str) -> Result<Option<Vec<DirEntry>>> {
        let path = normalize(path)?;
        let connection = self.lock()?;
        let namespace = ready_namespace(&connection)?;
        if !namespace.dirs.contains_key(&path) {
            return Ok(None);
        }
        let mut children: BTreeMap<String, DirEntry> = BTreeMap::new();
        for (child, stat) in &namespace.files {
            if parent(child) == Some(path.as_str())
                && let Some(child_name) = name(child)
            {
                children.insert(
                    child_name.to_string(),
                    DirEntry {
                        name: child_name.to_string(),
                        path: child.clone(),
                        kind: EntryKind::File,
                        size: stat.size,
                        mtime: stat.mtime,
                    },
                );
            }
        }
        for (child, mtime) in &namespace.dirs {
            if child != &path
                && parent(child) == Some(path.as_str())
                && let Some(child_name) = name(child)
            {
                children.insert(
                    child_name.to_string(),
                    DirEntry {
                        name: child_name.to_string(),
                        path: child.clone(),
                        kind: EntryKind::Dir,
                        size: 0,
                        mtime: *mtime,
                    },
                );
            }
        }
        Ok(Some(children.into_values().collect()))
    }

    /// The file bound at a ready path, with its NZB and layout.
    pub fn ready_file(&self, path: &str) -> Result<Option<ReadyFile>> {
        let path = normalize(path)?;
        let connection = self.lock()?;
        let row = connection
            .query_row(
                "SELECT s.slot, s.path, s.title_key, s.release_id, s.nzb_sha256, s.member_index,
                        s.size, s.mtime, s.binding_rev, n.nzb_blob, n.layout_json, n.release_name
                 FROM ready_slots s JOIN ready_nzbs n ON n.sha256 = s.nzb_sha256
                 WHERE s.path = ?1",
                [&path],
                |row| {
                    Ok((
                        binding_row(row)?,
                        stored_bytes(row, 9)?,
                        stored_bytes(row, 10)?,
                        row.get::<_, String>(11)?,
                    ))
                },
            )
            .optional()?;
        row.map(|(binding, nzb_blob, layout_json, release_name)| {
            Ok(ReadyFile {
                binding: finish_binding(binding)?,
                nzb_blob: unpack(&nzb_blob)?.into_owned(),
                layout_json: unpack_text(&layout_json)?,
                release_name,
            })
        })
        .transpose()
    }
}

/// The Last-Modified a bind publishes (GH-167). The time stored for the path
/// stays while the content (NZB, member and size) is the one it was stored
/// for, whichever slot or binding revision serves it. New content takes the
/// binding's time, and always a later one than the path had, so a changed
/// file changes once and Plex sees it. The result is stored for the next bind.
fn stable_mtime(
    connection: &Connection,
    path: &str,
    binding: &ReadyBinding,
    size: i64,
) -> Result<i64> {
    let member = i64::from(binding.member_index);
    let known: Option<(String, i64, i64, i64)> = connection
        .query_row(
            "SELECT nzb_sha256, member_index, size, mtime FROM ready_path_times WHERE path = ?1",
            [path],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
        )
        .optional()?;
    let mtime = match known {
        Some((sha, index, old_size, mtime))
            if sha == binding.nzb_sha256 && index == member && old_size == size =>
        {
            return Ok(mtime);
        }
        Some((_, _, _, old)) => binding.mtime.max(old + 1),
        None => binding.mtime,
    };
    connection.execute(
        "INSERT INTO ready_path_times (path, nzb_sha256, member_index, size, mtime)
         VALUES (?1, ?2, ?3, ?4, ?5)
         ON CONFLICT(path) DO UPDATE SET nzb_sha256 = excluded.nzb_sha256,
             member_index = excluded.member_index, size = excluded.size,
             mtime = excluded.mtime",
        params![path, binding.nzb_sha256, member, size, mtime],
    )?;
    Ok(mtime)
}

/// `/Movies/<dir>` or `/TV/<show>` of a file's path.
fn top_dir(path: &str) -> Option<String> {
    let mut parts = path.trim_start_matches('/').splitn(3, '/');
    let (root, dir) = (parts.next()?, parts.next()?);
    parts.next()?;
    Some(format!("/{root}/{dir}"))
}

/// Record the folder a title was just published in (GH-169). A title spread
/// over several folders keeps the remembered one while a file is still there.
fn remember_title_dir(connection: &Connection, title_key: &str, path: &str) -> Result<()> {
    let Some(dir) = top_dir(path) else {
        return Ok(());
    };
    let known: Option<String> = connection
        .query_row(
            "SELECT dir FROM ready_title_dirs WHERE title_key = ?1",
            [title_key],
            |row| row.get(0),
        )
        .optional()?;
    if let Some(known) = known {
        if known == dir {
            return Ok(());
        }
        let mut statement =
            connection.prepare("SELECT path FROM ready_slots WHERE title_key = ?1")?;
        let mut rows = statement.query([title_key])?;
        while let Some(row) = rows.next()? {
            if top_dir(&row.get::<_, String>(0)?).as_deref() == Some(known.as_str()) {
                return Ok(());
            }
        }
    }
    connection.execute(
        "INSERT INTO ready_title_dirs (title_key, dir) VALUES (?1, ?2)
         ON CONFLICT(title_key) DO UPDATE SET dir = excluded.dir",
        [title_key, dir.as_str()],
    )?;
    Ok(())
}

/// A slot's path must not equal another slot's, sit under another slot's
/// file, or have another slot's file under it.
fn check_ready_destination(connection: &Connection, path: &str, slot: &str) -> Result<()> {
    let mut statement = connection.prepare("SELECT slot, path FROM ready_slots")?;
    let mut rows = statement.query([])?;
    while let Some(row) = rows.next()? {
        let other: String = row.get(0)?;
        let existing: String = row.get(1)?;
        if other == slot {
            continue;
        }
        if existing == path || within(&existing, path) {
            return Err(CatalogError::AlreadyExists(path.to_string()));
        }
        if within(path, &existing) {
            return Err(CatalogError::NotADirectory(existing));
        }
    }
    Ok(())
}

#[derive(Default)]
struct ReadyNamespace {
    files: BTreeMap<String, Stat>,
    dirs: BTreeMap<String, i64>,
}

fn ready_namespace(connection: &Connection) -> Result<ReadyNamespace> {
    let mut namespace = ReadyNamespace::default();
    namespace.dirs.insert("/".into(), 0);
    for root in READY_ROOTS {
        namespace.dirs.insert(root.into(), 0);
    }
    let mut statement = connection.prepare("SELECT path, size, mtime FROM ready_slots")?;
    let mut rows = statement.query([])?;
    while let Some(row) = rows.next()? {
        let path: String = row.get(0)?;
        let size: i64 = row.get(1)?;
        let mtime: i64 = row.get(2)?;
        let size = u64::try_from(size)
            .map_err(|_| CatalogError::Corrupt(format!("negative size for {path:?}")))?;
        if !path.starts_with('/') {
            return Err(CatalogError::Corrupt(format!(
                "stored ready path is not absolute: {path:?}"
            )));
        }
        for directory in ancestors(&path) {
            let dir = namespace.dirs.entry(directory).or_default();
            *dir = (*dir).max(mtime);
        }
        namespace.files.insert(
            path.clone(),
            Stat {
                path,
                kind: EntryKind::File,
                size,
                mtime,
            },
        );
    }
    Ok(namespace)
}
