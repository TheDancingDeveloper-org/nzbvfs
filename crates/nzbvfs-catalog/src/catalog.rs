//! The catalogue connection and its operations.

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;

use nzbvfs_engine::Layout;
use rusqlite::{Connection, OptionalExtension, TransactionBehavior, params};

use crate::error::{CatalogError, Result, is_unique_violation};
use crate::migrate;
use crate::model::{DirEntry, EntryKind, Member, NewMember, RebindConflict, Stat, State};
use crate::path::{ancestors, like_subtree, name, normalize, parent, within};

pub(crate) const MEMBER_COLUMNS: &str = "id, path, nzb_blob, member_index, size, mtime, layout_json, \
                              state, sab_nzo_id, category, error, release_name, storage_dir";

/// Where a release came from: the SAB job, its NZB bytes and its category.
/// Every member row copies these, so they travel together.
#[derive(Clone, Copy)]
pub struct ReleaseOrigin<'a> {
    pub nzo_id: &'a str,
    pub nzb_blob: &'a [u8],
    pub category: &'a str,
    /// The release's SAB name, stored on every member row (WI-4486).
    pub release_name: &'a str,
    /// The job's storage directory as SAB reports it (WI-4513).
    pub storage_dir: &'a str,
}

/// A sqlite catalogue shared cheaply between threads.
#[derive(Clone)]
pub struct Catalog {
    inner: Arc<Mutex<Connection>>,
    /// The database file, for sizing its `-wal`; `None` for in-memory.
    db_path: Option<Arc<PathBuf>>,
}

/// Cap on the `-wal` file left behind after a checkpoint (WI-4509). Without
/// it sqlite keeps the file at its high-water mark forever.
const JOURNAL_SIZE_LIMIT_BYTES: i64 = 64 * 1024 * 1024;

/// The result of one `PRAGMA wal_checkpoint(TRUNCATE)`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CheckpointOutcome {
    /// True when a reader blocked the checkpoint, so the WAL was not reset.
    pub busy: bool,
    /// Frames in the WAL after the checkpoint.
    pub wal_frames: i64,
    /// Frames moved into the database file.
    pub checkpointed_frames: i64,
}

impl std::fmt::Debug for Catalog {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Catalog").finish_non_exhaustive()
    }
}

#[derive(Clone, Copy, Debug, Default)]
struct DirState {
    explicit_mtime: Option<i64>,
    descendant_mtime: i64,
}

impl DirState {
    fn mtime(self) -> i64 {
        self.explicit_mtime.unwrap_or(0).max(self.descendant_mtime)
    }
}

#[derive(Clone, Debug, Default)]
struct Namespace {
    files: BTreeMap<String, Stat>,
    dirs: BTreeMap<String, DirState>,
}

impl Catalog {
    /// Open (or create) a catalogue database and run its migrations.
    pub fn open(path: impl AsRef<Path>) -> Result<Self> {
        let path = path.as_ref();
        let mut catalog = Self::from_connection(Connection::open(path)?)?;
        catalog.db_path = Some(Arc::new(path.to_path_buf()));
        // A previous run may have left a large WAL behind (WI-4509).
        // Best effort: a reader elsewhere only delays the reset to the next
        // periodic checkpoint.
        let _ = catalog.checkpoint_truncate();
        Ok(catalog)
    }

    /// Run `PRAGMA wal_checkpoint(TRUNCATE)`: copy the WAL into the database
    /// and truncate the file. `busy` is set when a reader in another
    /// connection or process stopped it from resetting the WAL.
    pub fn checkpoint_truncate(&self) -> Result<CheckpointOutcome> {
        let connection = self.lock()?;
        let (busy, wal_frames, checkpointed_frames) =
            connection.query_row("PRAGMA wal_checkpoint(TRUNCATE)", [], |row| {
                Ok((
                    row.get::<_, i64>(0)?,
                    row.get::<_, i64>(1)?,
                    row.get::<_, i64>(2)?,
                ))
            })?;
        Ok(CheckpointOutcome {
            busy: busy != 0,
            wal_frames,
            checkpointed_frames,
        })
    }

    /// Size in bytes of the `-wal` file, or 0 when there is none (in-memory
    /// catalogue, or the WAL was truncated and removed).
    pub fn wal_bytes(&self) -> u64 {
        let Some(path) = &self.db_path else { return 0 };
        let mut wal = path.as_os_str().to_owned();
        wal.push("-wal");
        std::fs::metadata(wal).map_or(0, |meta| meta.len())
    }

    /// Open a private in-memory catalogue, for tests and one-shot imports.
    pub fn open_in_memory() -> Result<Self> {
        Self::from_connection(Connection::open_in_memory()?)
    }

    fn from_connection(mut connection: Connection) -> Result<Self> {
        connection.busy_timeout(Duration::from_secs(5))?;
        // `journal_mode` returns a row; execute_batch passes the statement to
        // sqlite3_exec, which ignores the result instead of failing on it.
        connection.execute_batch(
            "PRAGMA foreign_keys = ON;
             PRAGMA journal_mode = WAL;
             PRAGMA synchronous = FULL;",
        )?;
        connection.execute_batch(&format!(
            "PRAGMA journal_size_limit = {JOURNAL_SIZE_LIMIT_BYTES};"
        ))?;
        migrate::apply(&mut connection)?;
        Ok(Catalog {
            inner: Arc::new(Mutex::new(connection)),
            db_path: None,
        })
    }

    /// The applied schema version.
    pub fn schema_version(&self) -> Result<u32> {
        let connection = self.lock()?;
        migrate::version(&connection)
    }

    pub(crate) fn lock(&self) -> Result<MutexGuard<'_, Connection>> {
        self.inner.lock().map_err(|_| CatalogError::Poisoned)
    }

    /// Insert one member in `pending`. The path is normalised and checked
    /// against the member and directory namespaces before the schema's unique
    /// constraints see it.
    pub fn insert(&self, member: &NewMember) -> Result<i64> {
        let path = normalize(&member.path)?;
        if path == "/" {
            return Err(CatalogError::InvalidPath(
                "the root cannot be a member".into(),
            ));
        }
        if member.nzb_blob.is_empty() {
            return Err(CatalogError::InvalidPath(
                "a member must carry its NZB".into(),
            ));
        }
        let size = i64::try_from(member.size)
            .map_err(|_| CatalogError::InvalidPath("size does not fit sqlite".into()))?;
        let member_index = i64::from(member.member_index);

        let mut connection = self.lock()?;
        let tx = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
        check_file_destination(&tx, &path, None)?;

        let inserted = tx.execute(
            "INSERT INTO members
                (path, nzb_blob, member_index, size, mtime, layout_json,
                 state, sab_nzo_id, category, error, release_name, storage_dir)
             VALUES (?1, ?2, ?3, ?4, ?5, NULL, 'pending', ?6, ?7, NULL, ?8, ?9)",
            params![
                path,
                member.nzb_blob,
                member_index,
                size,
                member.mtime,
                member.sab_nzo_id,
                member.category,
                member.release_name,
                member.storage_dir,
            ],
        );
        match inserted {
            Ok(_) => {}
            Err(error) if is_unique_violation(&error) => {
                return Err(CatalogError::AlreadyExists(path));
            }
            Err(error) => return Err(error.into()),
        }
        let id = tx.last_insert_rowid();
        tx.commit()?;
        Ok(id)
    }

    /// Publish a pending member: validate and store the layout, take the final
    /// member size from it, store the caller's mtime, and set `ready` in one
    /// statement. A bad layout leaves the row untouched and `pending`.
    pub fn mark_ready(&self, id: i64, layout: &Layout, mtime: i64) -> Result<()> {
        let json = layout.to_json().map_err(CatalogError::from)?;

        let mut connection = self.lock()?;
        let tx = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let row: Option<(String, i64, String)> = tx
            .query_row(
                "SELECT path, member_index, state FROM members WHERE id = ?1",
                [id],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
            )
            .optional()?;
        let Some((path, member_index, state)) = row else {
            return Err(CatalogError::NotFound(format!("member id {id}")));
        };
        let state = State::parse(&state)?;
        if state != State::Pending {
            return Err(CatalogError::InvalidTransition {
                path,
                state: state.as_str(),
            });
        }
        let member_index = u32::try_from(member_index)
            .map_err(|_| CatalogError::Corrupt("negative member index".into()))?;
        let member = layout.members.get(member_index as usize).ok_or_else(|| {
            CatalogError::Corrupt(format!(
                "layout has no member index {member_index} for {path:?}"
            ))
        })?;
        let size = i64::try_from(member.size)
            .map_err(|_| CatalogError::InvalidPath("size does not fit sqlite".into()))?;

        let changed = tx.execute(
            "UPDATE members
             SET state = 'ready', layout_json = ?2, size = ?3, mtime = ?4, error = NULL
             WHERE id = ?1 AND state = 'pending'",
            params![id, json, size, mtime],
        )?;
        if changed != 1 {
            let now: Option<String> = tx
                .query_row("SELECT state FROM members WHERE id = ?1", [id], |row| {
                    row.get(0)
                })
                .optional()?;
            let Some(now) = now else {
                return Err(CatalogError::NotFound(format!("member id {id}")));
            };
            let state = State::parse(&now)?;
            return Err(CatalogError::InvalidTransition {
                path,
                state: state.as_str(),
            });
        }
        tx.commit()?;
        Ok(())
    }

    /// Fail a pending member with the reason Sonarr will see. Only `pending`
    /// rows move; a ready or failed row is refused.
    pub fn mark_failed(&self, id: i64, error: &str) -> Result<()> {
        if error.trim().is_empty() {
            return Err(CatalogError::InvalidPath(
                "a failed member needs an error".into(),
            ));
        }
        let mut connection = self.lock()?;
        let tx = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let row: Option<(String, String)> = tx
            .query_row(
                "SELECT path, state FROM members WHERE id = ?1",
                [id],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .optional()?;
        let Some((path, state)) = row else {
            return Err(CatalogError::NotFound(format!("member id {id}")));
        };
        let state = State::parse(&state)?;
        if state != State::Pending {
            return Err(CatalogError::InvalidTransition {
                path,
                state: state.as_str(),
            });
        }
        let changed = tx.execute(
            "UPDATE members
             SET state = 'failed', layout_json = NULL, error = ?2
             WHERE id = ?1 AND state = 'pending'",
            params![id, error],
        )?;
        if changed != 1 {
            return Err(CatalogError::InvalidTransition {
                path,
                state: state.as_str(),
            });
        }
        tx.commit()?;
        Ok(())
    }

    /// Fail back a published release (WI-4534): every `ready` row of `nzo_id`
    /// becomes `failed` with `error`, so history reports it Failed and the
    /// library stops serving it. Returns how many rows moved.
    pub fn fail_ready_nzo(&self, nzo_id: &str, error: &str) -> Result<usize> {
        if error.trim().is_empty() {
            return Err(CatalogError::InvalidPath(
                "a failed member needs an error".into(),
            ));
        }
        let mut connection = self.lock()?;
        let tx = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let changed = tx.execute(
            "UPDATE members
             SET state = 'failed', layout_json = NULL, error = ?2
             WHERE sab_nzo_id = ?1 AND state = 'ready'",
            params![nzo_id, error],
        )?;
        tx.commit()?;
        Ok(changed)
    }

    /// Publish one whole release in a single transaction: rename the row that
    /// carries the NZB, give every member its final path, and move all of them
    /// to `ready` together.
    ///
    /// This is what keeps history visible to Sonarr from showing half a
    /// release: until the commit there are no ready rows, and a failure at any
    /// step (a path that collides with a concurrent insert, a layout that has
    /// no member for an index) rolls the whole release back. The caller's
    /// `paths` are the sanitised, deduplicated member paths in layout order,
    /// and `paths[0]` belongs to `row_id`.
    pub fn publish_release(
        &self,
        row_id: i64,
        origin: ReleaseOrigin<'_>,
        paths: &[String],
        layout: &Layout,
        mtime: i64,
    ) -> Result<()> {
        if paths.is_empty() {
            return Err(CatalogError::InvalidPath("a release has no members".into()));
        }
        let json = layout.to_json().map_err(CatalogError::from)?;

        let mut connection = self.lock()?;
        let tx = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let row: Option<(String, String, i64)> = tx
            .query_row(
                "SELECT path, state, member_index FROM members WHERE id = ?1",
                [row_id],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
            )
            .optional()?;
        let Some((original, state, member_index)) = row else {
            return Err(CatalogError::NotFound(format!("member id {row_id}")));
        };
        let state = State::parse(&state)?;
        if state != State::Pending {
            return Err(CatalogError::InvalidTransition {
                path: original,
                state: state.as_str(),
            });
        }

        let first = normalize(&paths[0])?;
        if first != original {
            check_file_destination(&tx, &first, Some(row_id))?;
            tx.execute(
                "UPDATE members SET path = ?2 WHERE id = ?1",
                params![row_id, first],
            )?;
        }
        let member_index = u32::try_from(member_index)
            .map_err(|_| CatalogError::Corrupt("negative member index".into()))?;
        let size = member_size(layout, member_index)
            .map_err(|error| CatalogError::Corrupt(format!("{error} for row {row_id}")))?;
        tx.execute(
            "UPDATE members
             SET state = 'ready', layout_json = ?2, size = ?3, mtime = ?4, error = NULL
             WHERE id = ?1 AND state = 'pending'",
            params![row_id, json, size, mtime],
        )?;

        for (index, path) in paths.iter().enumerate().skip(1) {
            let path = normalize(path)?;
            check_file_destination(&tx, &path, None)?;
            let size = member_size(layout, index as u32).map_err(|error| {
                CatalogError::Corrupt(format!("{error} for release {}", origin.nzo_id))
            })?;
            tx.execute(
                "INSERT INTO members
                    (path, nzb_blob, member_index, size, mtime, layout_json,
                     state, sab_nzo_id, category, error, release_name, storage_dir)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, 'ready', ?7, ?8, NULL, ?9, ?10)",
                params![
                    path,
                    origin.nzb_blob,
                    i64::from(index as u32),
                    size,
                    mtime,
                    json,
                    origin.nzo_id,
                    origin.category,
                    origin.release_name,
                    (!origin.storage_dir.is_empty()).then_some(origin.storage_dir),
                ],
            )
            .map_err(|error| {
                if is_unique_violation(&error) {
                    CatalogError::AlreadyExists(path.clone())
                } else {
                    CatalogError::from(error)
                }
            })?;
        }
        tx.commit()?;
        Ok(())
    }

    /// One row by path, in any state. An absent path is `None`, never a panic.
    pub fn member(&self, path: &str) -> Result<Option<Member>> {
        let path = normalize(path)?;
        let connection = self.lock()?;
        self.member_on(&connection, &path)
    }

    /// One row by id, in any state.
    pub fn member_by_id(&self, id: i64) -> Result<Option<Member>> {
        let connection = self.lock()?;
        let sql = format!("SELECT {MEMBER_COLUMNS} FROM members WHERE id = ?1");
        let row = connection.query_row(&sql, [id], raw_member).optional()?;
        row.map(build_member).transpose()
    }

    fn member_on(&self, connection: &Connection, path: &str) -> Result<Option<Member>> {
        let sql = format!("SELECT {MEMBER_COLUMNS} FROM members WHERE path = ?1");
        let row = connection.query_row(&sql, [path], raw_member).optional()?;
        row.map(build_member).transpose()
    }

    /// Stat a path. Only `ready` members are visible as files; every ancestor
    /// of one is a directory, as is an explicit `mkdir`.
    pub fn stat(&self, path: &str) -> Result<Option<Stat>> {
        let path = normalize(path)?;
        let mut connection = self.lock()?;
        let tx = connection.transaction_with_behavior(TransactionBehavior::Deferred)?;
        let namespace = namespace(&tx)?;
        let stat = if let Some(file) = namespace.files.get(&path) {
            Some(file.clone())
        } else {
            namespace.dirs.get(&path).map(|dir| Stat {
                path: path.clone(),
                kind: EntryKind::Dir,
                size: 0,
                mtime: dir.mtime(),
            })
        };
        tx.commit()?;
        Ok(stat)
    }

    /// Strip a host mount prefix from every stored path, so the catalogue is
    /// relative to the mount root the filesystem serves as `/`.
    ///
    /// The filesystem answers `readdir` and `lookup` against catalogue paths
    /// directly, so a row carrying `/mnt/nzbvfs/complete/...` is invisible at
    /// `/complete/...`: the *arr sees an empty directory and refuses to import.
    /// Rows are written relative now; this repairs a catalogue written before
    /// that, and is a no-op on one that is already relative.
    ///
    /// Two rows can become one path once the prefix is stripped: a repaired
    /// `/mnt/nzbvfs/complete/x` and an already-relative `/complete/x`. That is
    /// not an error and does not abort the rebind. The newer row (the higher
    /// member id) keeps the path, the other is deleted, and the loss is written
    /// to `rebind_conflicts` and logged to stderr as a warning. The rest of the
    /// rebind still commits. Dropped rows are not counted.
    ///
    /// Returns the number of rows rewritten.
    pub fn rebind_mount_prefix(&self, prefix: &str) -> Result<usize> {
        let prefix = normalize(prefix)?;
        if prefix == "/" {
            return Ok(0);
        }
        let subtree = format!("{prefix}/");
        let like = like_subtree(&prefix);

        let mut connection = self.lock()?;
        let tx = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;

        let mut members =
            tx.prepare("SELECT id, path FROM members WHERE path LIKE ?1 ESCAPE '\\'")?;
        let rows: Vec<(i64, String)> = members
            .query_map([&like], |row| Ok((row.get(0)?, row.get(1)?)))?
            .collect::<std::result::Result<_, _>>()?;
        drop(members);

        let mut rewritten = 0;
        for (id, path) in rows {
            let Some(rest) = path.strip_prefix(&subtree) else {
                continue;
            };
            let rebound = format!("/{rest}");
            let existing: Option<i64> = tx
                .query_row(
                    "SELECT id FROM members WHERE path = ?1",
                    [&rebound],
                    |row| row.get(0),
                )
                .optional()?;
            let Some(existing_id) = existing else {
                tx.execute(
                    "UPDATE members SET path = ?2 WHERE id = ?1",
                    params![id, rebound],
                )
                .map_err(|error| {
                    if is_unique_violation(&error) {
                        CatalogError::AlreadyExists(rebound.clone())
                    } else {
                        CatalogError::from(error)
                    }
                })?;
                rewritten += 1;
                continue;
            };

            // Collision: keep the newer row (higher id) at the path, drop the other.
            let (kept, dropped) = if id > existing_id {
                (id, existing_id)
            } else {
                (existing_id, id)
            };
            tx.execute("DELETE FROM members WHERE id = ?1", [dropped])?;
            tx.execute(
                "INSERT INTO rebind_conflicts
                     (path, kept_member_id, dropped_member_id, recorded_at)
                 VALUES (?1, ?2, ?3, CAST(strftime('%s', 'now') AS INTEGER))",
                params![rebound, kept, dropped],
            )?;
            eprintln!(
                "nzbvfs-catalog: warning: {path} collides with {rebound} once {prefix} is \
                 stripped; kept member {kept}, dropped member {dropped}"
            );
            if kept == id {
                tx.execute(
                    "UPDATE members SET path = ?2 WHERE id = ?1",
                    params![id, rebound],
                )?;
                rewritten += 1;
            }
        }

        tx.execute("DELETE FROM directories WHERE path = ?1", [&prefix])?;
        let changed = tx.execute(
            "UPDATE directories
             SET path = '/' || substr(path, length(?1) + 2)
             WHERE path LIKE ?2 ESCAPE '\\'",
            params![prefix, like],
        )?;
        tx.commit()?;
        Ok(rewritten + changed)
    }

    /// The rows a startup rebind dropped on a path collision, oldest first.
    pub fn rebind_conflicts(&self) -> Result<Vec<RebindConflict>> {
        let connection = self.lock()?;
        let mut statement = connection.prepare(
            "SELECT path, kept_member_id, dropped_member_id, recorded_at
             FROM rebind_conflicts ORDER BY id",
        )?;
        let conflicts = statement
            .query_map([], |row| {
                Ok(RebindConflict {
                    path: row.get(0)?,
                    kept_member_id: row.get(1)?,
                    dropped_member_id: row.get(2)?,
                    recorded_at: row.get(3)?,
                })
            })?
            .collect::<std::result::Result<Vec<_>, _>>()?;
        Ok(conflicts)
    }

    /// List a directory's direct children, files and directories together,
    /// sorted by name. An absent path or a file is `None`.
    pub fn list_dir(&self, path: &str) -> Result<Option<Vec<DirEntry>>> {
        let path = normalize(path)?;
        let mut connection = self.lock()?;
        let tx = connection.transaction_with_behavior(TransactionBehavior::Deferred)?;
        let namespace = namespace(&tx)?;
        if namespace.files.contains_key(&path) || !namespace.dirs.contains_key(&path) {
            tx.commit()?;
            return Ok(None);
        }

        let mut children: BTreeMap<String, DirEntry> = BTreeMap::new();
        for (child_path, file) in &namespace.files {
            if parent(child_path) == Some(path.as_str())
                && let Some(child_name) = name(child_path)
            {
                children.insert(
                    child_name.to_string(),
                    DirEntry {
                        name: child_name.to_string(),
                        path: child_path.clone(),
                        kind: EntryKind::File,
                        size: file.size,
                        mtime: file.mtime,
                    },
                );
            }
        }
        for (child_path, dir) in &namespace.dirs {
            if child_path != &path
                && parent(child_path) == Some(path.as_str())
                && let Some(child_name) = name(child_path)
            {
                children.insert(
                    child_name.to_string(),
                    DirEntry {
                        name: child_name.to_string(),
                        path: child_path.clone(),
                        kind: EntryKind::Dir,
                        size: 0,
                        mtime: dir.mtime(),
                    },
                );
            }
        }
        tx.commit()?;
        Ok(Some(children.into_values().collect()))
    }

    /// Create an explicit directory. Its parent must already be a directory;
    /// unlike a rename, `mkdir` does not invent a chain of parents.
    pub fn mkdir(&self, path: &str, mtime: i64) -> Result<()> {
        let path = normalize(path)?;
        if path == "/" {
            return Err(CatalogError::AlreadyExists(path));
        }
        let mut connection = self.lock()?;
        let tx = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
        check_dir_destination(&tx, &path)?;
        let parent_path = parent(&path).ok_or_else(|| CatalogError::NotFound(path.clone()))?;
        if !is_dir(&tx, parent_path)? {
            return Err(CatalogError::NotADirectory(parent_path.to_string()));
        }
        let inserted = tx.execute(
            "INSERT INTO directories (path, mtime) VALUES (?1, ?2)",
            params![path, mtime],
        );
        match inserted {
            Ok(_) => {}
            Err(error) if is_unique_violation(&error) => {
                return Err(CatalogError::AlreadyExists(path));
            }
            Err(error) => return Err(error.into()),
        }
        tx.commit()?;
        Ok(())
    }

    /// Rename a member or a directory. Only `path` is rewritten; a directory
    /// rewrites the rows underneath it. Missing intermediate directories are
    /// derived from the new path.
    pub fn rename(&self, from: &str, to: &str) -> Result<()> {
        let from = normalize(from)?;
        let to = normalize(to)?;
        if from == "/" {
            return Err(CatalogError::InvalidPath(
                "the root cannot be renamed".into(),
            ));
        }
        let mut connection = self.lock()?;
        let tx = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;

        let source: Option<(i64, String)> = tx
            .query_row(
                "SELECT id, state FROM members WHERE path = ?1",
                [&from],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .optional()?;

        if let Some((id, _state)) = source {
            if from == to {
                tx.commit()?;
                return Ok(());
            }
            if to == "/" {
                return Err(CatalogError::AlreadyExists(to));
            }
            check_file_destination(&tx, &to, Some(id))?;
            let updated = tx.execute(
                "UPDATE members SET path = ?2 WHERE id = ?1",
                params![id, to],
            );
            match updated {
                Ok(_) => {}
                Err(error) if is_unique_violation(&error) => {
                    return Err(CatalogError::AlreadyExists(to));
                }
                Err(error) => return Err(error.into()),
            }
            tx.commit()?;
            return Ok(());
        }

        if !is_dir(&tx, &from)? {
            return Err(CatalogError::NotFound(from));
        }
        if from == to {
            tx.commit()?;
            return Ok(());
        }
        if within(&to, &from) {
            return Err(CatalogError::InvalidPath(format!(
                "cannot move {from:?} inside itself at {to:?}"
            )));
        }
        check_dir_destination(&tx, &to)?;

        let member_prefix = like_subtree(&from);
        tx.execute(
            "UPDATE members
             SET path = ?2 || substr(path, length(?1) + 1)
             WHERE path = ?1 OR path LIKE ?3 ESCAPE '\\'",
            params![from, to, member_prefix],
        )?;
        let dir_prefix = like_subtree(&from);
        tx.execute(
            "UPDATE directories
             SET path = ?2 || substr(path, length(?1) + 1)
             WHERE path = ?1 OR path LIKE ?3 ESCAPE '\\'",
            params![from, to, dir_prefix],
        )?;
        tx.commit()?;
        Ok(())
    }

    /// Remove one member row. A directory is refused here; use `rmdir`.
    pub fn unlink(&self, path: &str) -> Result<()> {
        let path = normalize(path)?;
        let mut connection = self.lock()?;
        let tx = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let removed = tx.execute("DELETE FROM members WHERE path = ?1", [&path])?;
        if removed == 0 {
            if is_dir(&tx, &path)? {
                return Err(CatalogError::IsADirectory(path));
            }
            return Err(CatalogError::NotFound(path));
        }
        tx.commit()?;
        Ok(())
    }

    /// Remove an empty explicit directory. Derived directories disappear with
    /// their last leaf and are not removed here.
    pub fn rmdir(&self, path: &str) -> Result<()> {
        let path = normalize(path)?;
        if path == "/" {
            return Err(CatalogError::NotEmpty(path));
        }
        let mut connection = self.lock()?;
        let tx = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
        if !is_dir(&tx, &path)? {
            return Err(CatalogError::NotFound(path));
        }
        let has_members: bool = tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM members WHERE path LIKE ?1 ESCAPE '\\')",
            [like_subtree(&path)],
            |row| row.get(0),
        )?;
        if has_members {
            return Err(CatalogError::NotEmpty(path));
        }
        let child_dirs: bool = tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM directories WHERE path LIKE ?1 ESCAPE '\\')",
            [like_subtree(&path)],
            |row| row.get(0),
        )?;
        if child_dirs {
            return Err(CatalogError::NotEmpty(path));
        }
        let removed = tx.execute("DELETE FROM directories WHERE path = ?1", [&path])?;
        if removed == 0 {
            return Err(CatalogError::NotEmpty(path));
        }
        tx.commit()?;
        Ok(())
    }

    /// Every member of one nzo, in member order. Pending, ready and failed rows
    /// are all returned; the SAB API derives its queue and history from them.
    pub fn members_for_nzo(&self, nzo_id: &str) -> Result<Vec<Member>> {
        let connection = self.lock()?;
        let sql = format!(
            "SELECT {MEMBER_COLUMNS} FROM members
             WHERE sab_nzo_id = ?1 ORDER BY member_index, id"
        );
        let mut statement = connection.prepare(&sql)?;
        let rows = statement.query_map([nzo_id], raw_member)?;
        rows.map(|row| build_member(row?)).collect()
    }

    /// Every nzo-labelled member, in insertion order.
    pub fn members_with_nzo(&self) -> Result<Vec<Member>> {
        let connection = self.lock()?;
        let sql = format!(
            "SELECT {MEMBER_COLUMNS} FROM members
             WHERE sab_nzo_id IS NOT NULL ORDER BY id"
        );
        let mut statement = connection.prepare(&sql)?;
        let rows = statement.query_map([], raw_member)?;
        rows.map(|row| build_member(row?)).collect()
    }

    /// Remove every row of one nzo. Returns how many rows went.
    pub fn delete_nzo(&self, nzo_id: &str) -> Result<usize> {
        let mut connection = self.lock()?;
        let tx = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let removed = tx.execute("DELETE FROM members WHERE sab_nzo_id = ?1", [nzo_id])?;
        tx.execute("DELETE FROM sab_forgotten WHERE nzo_id = ?1", [nzo_id])?;
        tx.commit()?;
        Ok(removed)
    }

    /// Remove one member by id. Used to roll back a partially published nzo.
    pub fn delete_member(&self, id: i64) -> Result<()> {
        let mut connection = self.lock()?;
        let tx = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let removed = tx.execute("DELETE FROM members WHERE id = ?1", [id])?;
        if removed == 0 {
            return Err(CatalogError::NotFound(format!("member id {id}")));
        }
        tx.commit()?;
        Ok(())
    }

    /// Hide a finished nzo from the SAB history without touching its rows. The
    /// published members stay visible, which is what Sonarr's import expects.
    pub fn forget_nzo(&self, nzo_id: &str, at: i64) -> Result<()> {
        let connection = self.lock()?;
        connection.execute(
            "INSERT INTO sab_forgotten (nzo_id, forgotten_at) VALUES (?1, ?2)
             ON CONFLICT(nzo_id) DO UPDATE SET forgotten_at = excluded.forgotten_at",
            params![nzo_id, at],
        )?;
        Ok(())
    }

    /// The nzos a history delete has hidden.
    pub fn forgotten_nzos(&self) -> Result<BTreeSet<String>> {
        let connection = self.lock()?;
        let mut statement = connection.prepare("SELECT nzo_id FROM sab_forgotten")?;
        let rows = statement.query_map([], |row| row.get::<_, String>(0))?;
        let mut out = BTreeSet::new();
        for row in rows {
            out.insert(row?);
        }
        Ok(out)
    }

    /// Whether a member row or an explicit directory equals or lies under
    /// `path`. `insert` is the authority; this only picks a free release name.
    pub fn path_in_use(&self, path: &str) -> Result<bool> {
        let path = normalize(path)?;
        let connection = self.lock()?;
        let subtree = like_subtree(&path);
        let member: bool = connection.query_row(
            "SELECT EXISTS(
                SELECT 1 FROM members WHERE path = ?1 OR path LIKE ?2 ESCAPE '\\'
            )",
            params![path, subtree],
            |row| row.get(0),
        )?;
        if member {
            return Ok(true);
        }
        let dir: bool = connection.query_row(
            "SELECT EXISTS(
                SELECT 1 FROM directories WHERE path = ?1 OR path LIKE ?2 ESCAPE '\\'
            )",
            params![path, subtree],
            |row| row.get(0),
        )?;
        Ok(dir)
    }
}

pub(crate) type RawMember = (
    i64,
    String,
    Vec<u8>,
    i64,
    i64,
    i64,
    Option<String>,
    String,
    Option<String>,
    Option<String>,
    Option<String>,
    Option<String>,
    Option<String>,
);

pub(crate) fn raw_member(row: &rusqlite::Row<'_>) -> rusqlite::Result<RawMember> {
    Ok((
        row.get(0)?,
        row.get(1)?,
        row.get(2)?,
        row.get(3)?,
        row.get(4)?,
        row.get(5)?,
        row.get(6)?,
        row.get(7)?,
        row.get(8)?,
        row.get(9)?,
        row.get(10)?,
        row.get(11)?,
        row.get(12)?,
    ))
}

pub(crate) fn build_member(raw: RawMember) -> Result<Member> {
    let (
        id,
        path,
        nzb_blob,
        member_index,
        size,
        mtime,
        layout_json,
        state,
        sab_nzo_id,
        category,
        error,
        release_name,
        storage_dir,
    ) = raw;
    let member_index = u32::try_from(member_index)
        .map_err(|_| CatalogError::Corrupt("negative member index".into()))?;
    let size = u64::try_from(size)
        .map_err(|_| CatalogError::Corrupt(format!("negative size for {path:?}")))?;
    Ok(Member {
        id,
        path,
        nzb_blob,
        member_index,
        size,
        mtime,
        layout_json,
        state: State::parse(&state)?,
        sab_nzo_id,
        category,
        error,
        release_name,
        storage_dir,
    })
}

fn namespace(connection: &Connection) -> Result<Namespace> {
    let mut namespace = Namespace::default();
    namespace.dirs.insert(
        "/".into(),
        DirState {
            explicit_mtime: Some(0),
            descendant_mtime: 0,
        },
    );

    let mut files =
        connection.prepare("SELECT path, size, mtime FROM members WHERE state = 'ready'")?;
    let mut rows = files.query([])?;
    while let Some(row) = rows.next()? {
        let path: String = row.get(0)?;
        let size: i64 = row.get(1)?;
        let mtime: i64 = row.get(2)?;
        let size = u64::try_from(size)
            .map_err(|_| CatalogError::Corrupt(format!("negative size for {path:?}")))?;
        if !path.starts_with('/') {
            return Err(CatalogError::Corrupt(format!(
                "stored path is not absolute: {path:?}"
            )));
        }
        for directory in ancestors(&path) {
            let dir = namespace.dirs.entry(directory).or_default();
            dir.descendant_mtime = dir.descendant_mtime.max(mtime);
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

    let mut directories = connection.prepare("SELECT path, mtime FROM directories")?;
    let mut rows = directories.query([])?;
    while let Some(row) = rows.next()? {
        let path: String = row.get(0)?;
        let mtime: i64 = row.get(1)?;
        if !path.starts_with('/') {
            return Err(CatalogError::Corrupt(format!(
                "stored directory is not absolute: {path:?}"
            )));
        }
        for directory in ancestors(&path) {
            let dir = namespace.dirs.entry(directory).or_default();
            dir.descendant_mtime = dir.descendant_mtime.max(mtime);
        }
        namespace.dirs.entry(path).or_default().explicit_mtime = Some(mtime);
    }

    Ok(namespace)
}

fn check_file_destination(connection: &Connection, path: &str, ignore: Option<i64>) -> Result<()> {
    let mut members = connection.prepare("SELECT id, path FROM members")?;
    let mut rows = members.query([])?;
    while let Some(row) = rows.next()? {
        let id: i64 = row.get(0)?;
        let existing: String = row.get(1)?;
        if Some(id) == ignore {
            continue;
        }
        if existing == path {
            return Err(CatalogError::AlreadyExists(path.to_string()));
        }
        if within(path, &existing) {
            return Err(CatalogError::NotADirectory(existing));
        }
        if within(&existing, path) {
            return Err(CatalogError::AlreadyExists(path.to_string()));
        }
    }
    let mut directories = connection.prepare("SELECT path FROM directories")?;
    let mut rows = directories.query([])?;
    while let Some(row) = rows.next()? {
        let existing: String = row.get(0)?;
        if within(&existing, path) {
            return Err(CatalogError::AlreadyExists(path.to_string()));
        }
    }
    Ok(())
}

fn check_dir_destination(connection: &Connection, path: &str) -> Result<()> {
    let mut members = connection.prepare("SELECT path FROM members")?;
    let mut rows = members.query([])?;
    while let Some(row) = rows.next()? {
        let existing: String = row.get(0)?;
        if existing == path || within(&existing, path) {
            return Err(CatalogError::AlreadyExists(path.to_string()));
        }
        if within(path, &existing) {
            return Err(CatalogError::NotADirectory(existing));
        }
    }
    let mut directories = connection.prepare("SELECT path FROM directories")?;
    let mut rows = directories.query([])?;
    while let Some(row) = rows.next()? {
        let existing: String = row.get(0)?;
        if within(&existing, path) {
            return Err(CatalogError::AlreadyExists(path.to_string()));
        }
    }
    Ok(())
}

fn is_dir(connection: &Connection, path: &str) -> Result<bool> {
    if path == "/" {
        return Ok(true);
    }
    let explicit: bool = connection.query_row(
        "SELECT EXISTS(SELECT 1 FROM directories WHERE path = ?1)",
        [path],
        |row| row.get(0),
    )?;
    if explicit {
        return Ok(true);
    }
    let derived: bool = connection.query_row(
        "SELECT EXISTS(
            SELECT 1 FROM members
            WHERE state = 'ready' AND path LIKE ?1 ESCAPE '\\'
        )",
        [like_subtree(path)],
        |row| row.get(0),
    )?;
    Ok(derived)
}

/// The decoded size of one member in a layout.
fn member_size(layout: &Layout, index: u32) -> std::result::Result<i64, String> {
    let member = layout
        .members
        .get(index as usize)
        .ok_or_else(|| format!("layout has no member index {index}"))?;
    i64::try_from(member.size).map_err(|_| "member size does not fit sqlite".to_string())
}
