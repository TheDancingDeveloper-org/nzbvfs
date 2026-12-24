//! What the server needs from the catalogue and the engine, as a trait, and
//! the real implementation over both.
//!
//! The trait is the seam the conformance tests use: a fake in-memory library
//! exercises the HTTP and WebDAV behaviour without a provider, and one test
//! drives [`CatalogLibrary`] over the mock NNTP fixture.

use std::collections::HashMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant};

use nzbvfs_article::StreamBoard;
use nzbvfs_catalog::{Catalog, CatalogError, EntryKind, ReadyBinding, ReadyFile, State};
use nzbvfs_engine::{ArticleError, ByteSource, Engine, Member as EngineMember, ReadError};

pub type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Kind {
    File,
    Dir,
}

/// One file or directory. `size` is 0 for a directory.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Entry {
    pub name: String,
    pub path: String,
    pub kind: Kind,
    pub size: u64,
    pub mtime: i64,
}

/// A failure the server maps to a 5xx. `retryable` becomes 503 (a timeout, a
/// repair still running), anything else 502.
#[derive(Clone, Debug)]
pub struct LibraryError {
    pub retryable: bool,
    pub message: String,
}

impl LibraryError {
    pub fn new(retryable: bool, message: impl Into<String>) -> Self {
        LibraryError {
            retryable,
            message: message.into(),
        }
    }
}

impl std::fmt::Display for LibraryError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.message)
    }
}

impl std::error::Error for LibraryError {}

/// A path is always absolute and normalised by the server (`/`, `/a/b`), never
/// containing `..`, empty components or NUL.
pub trait Library: Send + Sync + 'static {
    /// `None` when the path does not exist.
    fn stat<'a>(&'a self, path: &'a str) -> BoxFuture<'a, Result<Option<Entry>, LibraryError>>;
    /// Direct children, sorted by name. `None` for a missing path or a file.
    fn list<'a>(&'a self, path: &'a str)
    -> BoxFuture<'a, Result<Option<Vec<Entry>>, LibraryError>>;
    /// Open a file for reading. `None` when it is missing or not a file.
    fn open<'a>(
        &'a self,
        path: &'a str,
    ) -> BoxFuture<'a, Result<Option<Box<dyn FileReader>>, LibraryError>>;
}

pub trait FileReader: Send + Sync {
    fn size(&self) -> u64;
    /// Fill as much of `buf` as the file allows from `offset`; a short count
    /// means end of file.
    fn read_at<'a>(
        &'a self,
        offset: u64,
        buf: &'a mut [u8],
    ) -> BoxFuture<'a, Result<usize, LibraryError>>;
}

/// How long a release keeps its read-ahead after its last HTTP reader goes
/// away. rclone issues many short ranged requests per file; stopping the
/// prefetch between two of them would throw away the window the next one
/// needs, so the stop waits for a quiet gap (the FUSE mount stops on close).
const PREFETCH_GRACE: Duration = Duration::from_secs(5);

type Active = Arc<Mutex<HashMap<String, usize>>>;

/// Where the ready tree (WI-5512) is mounted in the served namespace.
pub const READY_ROOT: &str = "/ready";

/// How long a ready path keeps serving its old binding after its last reader
/// closes. rclone reads a file as a run of short ranged requests, each its
/// own open; a rebind landing between two of them must not switch the bytes
/// (or the size) under a playback, so the old member stays until the path
/// has been quiet this long (design §3.3, "rebind only while idle").
pub const READY_REBIND_GRACE: Duration = Duration::from_secs(30);

/// Why a read on a ready path failed for good (WI-5513, ED-2).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum ReadyFailureReason {
    /// Articles are gone and nothing rebuilt them (missing, corrupt, repair
    /// failed or not covered).
    MissingArticles,
    /// The stored layout does not cover the size the path serves.
    SizeMismatch,
}

impl ReadyFailureReason {
    pub fn as_str(self) -> &'static str {
        match self {
            ReadyFailureReason::MissingArticles => "missing_articles",
            ReadyFailureReason::SizeMismatch => "size_mismatch",
        }
    }

    /// The reason a failed read gives, or `None` when asking again may work
    /// (a timeout, a repair still running, a refused login).
    pub fn of(error: &ReadError) -> Option<Self> {
        match error {
            ReadError::Article(ArticleError::Missing { .. } | ArticleError::Corrupt { .. })
            | ReadError::Repair { .. }
            | ReadError::RepairNotCovered => Some(ReadyFailureReason::MissingArticles),
            ReadError::InvalidLayout { .. } | ReadError::OutOfRange { .. } => {
                Some(ReadyFailureReason::SizeMismatch)
            }
            ReadError::Article(_) | ReadError::RepairPending { .. } => None,
        }
    }
}

/// A ready path whose read failed for good: the binding it served, why, and
/// the layout's size when that is the trouble.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ReadyReadFailure {
    /// The served path (`/ready/...`).
    pub path: String,
    pub binding: ReadyBinding,
    pub reason: ReadyFailureReason,
    pub offset: Option<u64>,
    /// The member's size by its layout, for a size mismatch found at open.
    pub actual_size: Option<u64>,
    pub detail: String,
}

/// Told about every ready-path read that fails for good. It is called on the
/// read path, so it must not block: queue the work and return. Repeats (each
/// retry of a broken read) arrive too; deduplication is the sink's job.
pub trait ReadyFailureSink: Send + Sync + 'static {
    fn read_failed(&self, failure: ReadyReadFailure);
}

/// The member a ready path is serving, kept while readers use it.
struct ReadyPin<S: ByteSource> {
    binding: ReadyBinding,
    sha: String,
    member_index: u32,
    member: Arc<EngineMember<S>>,
    release_id: String,
    size: u64,
    mtime: i64,
    readers: usize,
    idle_since: Option<Instant>,
}

impl<S: ByteSource> ReadyPin<S> {
    fn busy(&self, grace: Duration) -> bool {
        self.readers > 0 || self.idle_since.is_some_and(|at| at.elapsed() < grace)
    }
}

type ReadyPins<S> = Arc<Mutex<HashMap<String, ReadyPin<S>>>>;

/// Releases a reader's hold on a ready pin when the reader goes away.
struct PinGuard<S: ByteSource> {
    pins: ReadyPins<S>,
    path: String,
    sha: String,
}

impl<S: ByteSource> Drop for PinGuard<S> {
    fn drop(&mut self) {
        let mut pins = self.pins.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(pin) = pins.get_mut(&self.path)
            && pin.sha == self.sha
        {
            pin.readers = pin.readers.saturating_sub(1);
            if pin.readers == 0 {
                pin.idle_since = Some(Instant::now());
            }
        }
    }
}

/// The ready-tree path of a served path: `/ready` is the ready root `/`.
fn ready_rel(path: &str) -> Option<&str> {
    if path == READY_ROOT {
        return Some("/");
    }
    path.strip_prefix(READY_ROOT)
        .filter(|rest| rest.starts_with('/'))
}

fn served_path(rel: &str) -> String {
    if rel == "/" {
        READY_ROOT.to_string()
    } else {
        format!("{READY_ROOT}{rel}")
    }
}

/// The catalogue and engine, served the way the FUSE mount serves them, plus
/// the ready tree under [`READY_ROOT`].
pub struct CatalogLibrary<S: ByteSource> {
    catalog: Catalog,
    engine: Arc<Engine<S>>,
    runtime: tokio::runtime::Handle,
    active: Active,
    pins: ReadyPins<S>,
    grace: Duration,
    failures: Option<Arc<dyn ReadyFailureSink>>,
    streams: Option<Arc<StreamBoard>>,
}

impl<S: ByteSource> CatalogLibrary<S> {
    /// `runtime` is the runtime the engine's reads run on (the caller's own).
    pub fn new(catalog: Catalog, engine: Arc<Engine<S>>, runtime: tokio::runtime::Handle) -> Self {
        CatalogLibrary {
            catalog,
            engine,
            runtime,
            active: Active::default(),
            pins: Arc::new(Mutex::new(HashMap::new())),
            grace: READY_REBIND_GRACE,
            failures: None,
            streams: None,
        }
    }

    /// Record reads on `board` and rank each file's read-ahead by it
    /// (WI-6419).
    pub fn with_stream_board(mut self, board: Arc<StreamBoard>) -> Self {
        self.streams = Some(board);
        self
    }

    /// Tie `reader`, serving `path`, to the stream board.
    fn track(&self, reader: &mut CatalogReader<S>, path: &str) {
        let Some(board) = &self.streams else {
            return;
        };
        board.note_read(path, 0);
        let (ranked, key) = (board.clone(), path.to_string());
        reader
            .member
            .set_speculation(path, Arc::new(move || ranked.speculation_class(&key)));
        reader.stream = Some((board.clone(), path.to_string()));
    }

    /// Report ready-path reads that fail for good to `sink` (WI-5513).
    pub fn with_ready_failures(mut self, sink: Arc<dyn ReadyFailureSink>) -> Self {
        self.failures = Some(sink);
        self
    }

    /// Override [`READY_REBIND_GRACE`] (tests).
    pub fn with_ready_grace(mut self, grace: Duration) -> Self {
        self.grace = grace;
        self
    }

    /// The pinned (size, mtime) of a ready path still serving an old binding.
    fn pinned(&self, path: &str) -> Option<(u64, i64)> {
        let mut pins = self.pins.lock().unwrap_or_else(PoisonError::into_inner);
        let grace = self.grace;
        pins.retain(|_, pin| pin.busy(grace));
        pins.get(path).map(|pin| (pin.size, pin.mtime))
    }

    fn open_ready_member(
        &self,
        path: &str,
        file: &ReadyFile,
    ) -> Result<(Arc<EngineMember<S>>, String), LibraryError> {
        let layout = file.layout().map_err(|error| {
            LibraryError::new(false, format!("{path}: unreadable layout: {error}"))
        })?;
        let release_id = file.engine_release_id();
        let password = if self.engine.is_open(&release_id) {
            None
        } else {
            nzbvfs_engine::nzb_password(&file.nzb_blob)
        };
        let release = self
            .engine
            .reopen_named(&release_id, &file.release_name, layout, password.as_deref())
            .map_err(|error| LibraryError::new(false, format!("{path}: reopen failed: {error}")))?;
        let index = file.binding.member_index as usize;
        let member = release
            .member(index)
            .cloned()
            .ok_or_else(|| LibraryError::new(false, format!("{path}: member {index} missing")))?;
        if member.size() != file.binding.size {
            let detail = format!(
                "{path}: catalogue size {} differs from the layout's {}",
                file.binding.size,
                member.size()
            );
            if let Some(sink) = &self.failures {
                sink.read_failed(ReadyReadFailure {
                    path: path.to_string(),
                    binding: file.binding.clone(),
                    reason: ReadyFailureReason::SizeMismatch,
                    offset: None,
                    actual_size: Some(member.size()),
                    detail: detail.clone(),
                });
            }
            return Err(LibraryError::new(false, detail));
        }
        Ok((member, release_id))
    }

    /// Open a ready path. A path whose binding changed while it was being
    /// read keeps its old member until it has been idle for the grace.
    async fn open_ready(
        &self,
        path: &str,
        rel: &str,
    ) -> Result<Option<Box<dyn FileReader>>, LibraryError> {
        let owned = rel.to_string();
        let file = self
            .blocking(move |catalog| catalog.ready_file(&owned))
            .await?;
        let grace = self.grace;
        let pinned = {
            let mut pins = self.pins.lock().unwrap_or_else(PoisonError::into_inner);
            pins.retain(|_, pin| pin.busy(grace));
            match pins.get_mut(path) {
                Some(pin)
                    if pin.busy(grace)
                        || file.as_ref().is_some_and(|file| {
                            file.binding.nzb_sha256 == pin.sha
                                && file.binding.member_index == pin.member_index
                        }) =>
                {
                    pin.readers += 1;
                    pin.idle_since = None;
                    Some((
                        pin.member.clone(),
                        pin.release_id.clone(),
                        pin.sha.clone(),
                        pin.size,
                        pin.binding.clone(),
                    ))
                }
                _ => None,
            }
        };
        let (member, release_id, sha, size, binding) = match pinned {
            Some(pinned) => pinned,
            None => {
                let Some(file) = file else {
                    return Ok(None);
                };
                let (member, release_id) = self.open_ready_member(path, &file)?;
                let mut pins = self.pins.lock().unwrap_or_else(PoisonError::into_inner);
                match pins.get_mut(path) {
                    // Another request pinned the path meanwhile: share it.
                    Some(pin) if pin.busy(grace) => {
                        pin.readers += 1;
                        pin.idle_since = None;
                        (
                            pin.member.clone(),
                            pin.release_id.clone(),
                            pin.sha.clone(),
                            pin.size,
                            pin.binding.clone(),
                        )
                    }
                    _ => {
                        pins.insert(
                            path.to_string(),
                            ReadyPin {
                                binding: file.binding.clone(),
                                sha: file.binding.nzb_sha256.clone(),
                                member_index: file.binding.member_index,
                                member: member.clone(),
                                release_id: release_id.clone(),
                                size: file.binding.size,
                                mtime: file.binding.mtime,
                                readers: 1,
                                idle_since: None,
                            },
                        );
                        (
                            member,
                            release_id,
                            file.binding.nzb_sha256.clone(),
                            file.binding.size,
                            file.binding,
                        )
                    }
                }
            }
        };
        let guard = PinGuard {
            pins: self.pins.clone(),
            path: path.to_string(),
            sha,
        };
        let mut reader = self.catalog_reader(member, size, None, release_id, Some(guard));
        reader.ready = self
            .failures
            .clone()
            .map(|sink| (path.to_string(), binding, sink));
        self.track(&mut reader, path);
        Ok(Some(Box::new(reader)))
    }

    fn reader(
        &self,
        member: Arc<EngineMember<S>>,
        size: u64,
        member_id: Option<i64>,
        release_id: String,
        pin: Option<PinGuard<S>>,
        path: &str,
    ) -> Box<dyn FileReader> {
        let mut reader = self.catalog_reader(member, size, member_id, release_id, pin);
        self.track(&mut reader, path);
        Box::new(reader)
    }

    fn catalog_reader(
        &self,
        member: Arc<EngineMember<S>>,
        size: u64,
        member_id: Option<i64>,
        release_id: String,
        pin: Option<PinGuard<S>>,
    ) -> CatalogReader<S> {
        *self
            .active
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .entry(release_id.clone())
            .or_default() += 1;
        CatalogReader {
            member,
            size,
            member_id,
            release_id,
            catalog: self.catalog.clone(),
            active: self.active.clone(),
            runtime: self.runtime.clone(),
            _pin: pin,
            ready: None,
            stream: None,
        }
    }

    /// Catalogue calls take a SQLite lock and rebuild the namespace: keep them
    /// off the async worker threads.
    async fn blocking<T, F>(&self, work: F) -> Result<T, LibraryError>
    where
        T: Send + 'static,
        F: FnOnce(&Catalog) -> Result<T, CatalogError> + Send + 'static,
    {
        let catalog = self.catalog.clone();
        match tokio::task::spawn_blocking(move || work(&catalog)).await {
            Ok(Ok(value)) => Ok(value),
            Ok(Err(CatalogError::InvalidPath(detail))) => {
                Err(LibraryError::new(false, format!("invalid path: {detail}")))
            }
            Ok(Err(error)) => Err(LibraryError::new(true, format!("catalogue: {error}"))),
            Err(error) => Err(LibraryError::new(true, format!("catalogue task: {error}"))),
        }
    }

    fn open_member(
        &self,
        path: &str,
        row: &nzbvfs_catalog::Member,
    ) -> Result<(Arc<EngineMember<S>>, String), LibraryError> {
        // The same calls as `nzbvfs-fuse` `open_member`: stored layout, the
        // password from the NZB blob only the first time, `reopen_named`.
        let layout = row
            .layout()
            .map_err(|error| {
                LibraryError::new(false, format!("{path}: unreadable layout: {error}"))
            })?
            .ok_or_else(|| LibraryError::new(false, format!("{path}: no stored layout")))?;
        let release_id = row.sab_nzo_id.clone().unwrap_or_else(|| row.path.clone());
        let password = if self.engine.is_open(&release_id) {
            None
        } else {
            nzbvfs_engine::nzb_password(&row.nzb_blob)
        };
        let release = self
            .engine
            .reopen_named(&release_id, &row.release(), layout, password.as_deref())
            .map_err(|error| LibraryError::new(false, format!("{path}: reopen failed: {error}")))?;
        let index = usize::try_from(row.member_index)
            .map_err(|_| LibraryError::new(false, format!("{path}: bad member index")))?;
        let member = release
            .member(index)
            .cloned()
            .ok_or_else(|| LibraryError::new(false, format!("{path}: member {index} missing")))?;
        Ok((member, release_id))
    }
}

fn entry_of(stat: nzbvfs_catalog::Stat) -> Entry {
    let name = stat.path.rsplit('/').next().unwrap_or("").to_string();
    Entry {
        name,
        path: stat.path,
        kind: kind_of(stat.kind),
        size: stat.size,
        mtime: stat.mtime,
    }
}

fn ready_entry(stat: nzbvfs_catalog::Stat) -> Entry {
    let path = served_path(&stat.path);
    Entry {
        name: path.rsplit('/').next().unwrap_or("").to_string(),
        path,
        kind: kind_of(stat.kind),
        size: stat.size,
        mtime: stat.mtime,
    }
}

fn kind_of(kind: EntryKind) -> Kind {
    match kind {
        EntryKind::File => Kind::File,
        EntryKind::Dir => Kind::Dir,
    }
}

impl<S: ByteSource> Library for CatalogLibrary<S> {
    fn stat<'a>(&'a self, path: &'a str) -> BoxFuture<'a, Result<Option<Entry>, LibraryError>> {
        Box::pin(async move {
            if let Some(rel) = ready_rel(path) {
                let owned = rel.to_string();
                let stat = self
                    .blocking(move |catalog| catalog.ready_stat(&owned))
                    .await?;
                let pinned = self.pinned(path);
                return Ok(match (stat, pinned) {
                    (Some(stat), Some((size, mtime))) if stat.kind == EntryKind::File => {
                        Some(Entry {
                            size,
                            mtime,
                            ..ready_entry(stat)
                        })
                    }
                    (Some(stat), _) => Some(ready_entry(stat)),
                    // Unbound while being read: still there for its reader.
                    (None, Some((size, mtime))) => Some(Entry {
                        name: path.rsplit('/').next().unwrap_or("").to_string(),
                        path: path.to_string(),
                        kind: Kind::File,
                        size,
                        mtime,
                    }),
                    (None, None) => None,
                });
            }
            let path = path.to_string();
            let stat = self.blocking(move |catalog| catalog.stat(&path)).await?;
            Ok(stat.map(entry_of))
        })
    }

    fn list<'a>(
        &'a self,
        path: &'a str,
    ) -> BoxFuture<'a, Result<Option<Vec<Entry>>, LibraryError>> {
        Box::pin(async move {
            if let Some(rel) = ready_rel(path) {
                let owned = rel.to_string();
                let listing = self
                    .blocking(move |catalog| catalog.ready_list_dir(&owned))
                    .await?;
                return Ok(listing.map(|entries| {
                    entries
                        .into_iter()
                        .map(|entry| {
                            let path = served_path(&entry.path);
                            let (size, mtime) = match (entry.kind, self.pinned(&path)) {
                                (EntryKind::File, Some(pinned)) => pinned,
                                _ => (entry.size, entry.mtime),
                            };
                            Entry {
                                name: entry.name,
                                path,
                                kind: kind_of(entry.kind),
                                size,
                                mtime,
                            }
                        })
                        .collect()
                }));
            }
            let root = path == "/";
            let path = path.to_string();
            let listing = self
                .blocking(move |catalog| catalog.list_dir(&path))
                .await?;
            Ok(listing.map(|entries| {
                let mut entries: Vec<Entry> = entries
                    .into_iter()
                    .filter(|entry| !(root && entry.path == READY_ROOT))
                    .map(|entry| Entry {
                        name: entry.name,
                        path: entry.path,
                        kind: kind_of(entry.kind),
                        size: entry.size,
                        mtime: entry.mtime,
                    })
                    .collect();
                if root {
                    entries.push(Entry {
                        name: READY_ROOT.trim_start_matches('/').to_string(),
                        path: READY_ROOT.to_string(),
                        kind: Kind::Dir,
                        size: 0,
                        mtime: 0,
                    });
                    entries.sort_by(|a, b| a.name.cmp(&b.name));
                }
                entries
            }))
        })
    }

    fn open<'a>(
        &'a self,
        path: &'a str,
    ) -> BoxFuture<'a, Result<Option<Box<dyn FileReader>>, LibraryError>> {
        Box::pin(async move {
            if let Some(rel) = ready_rel(path) {
                return self.open_ready(path, rel).await;
            }
            let owned = path.to_string();
            let row = self.blocking(move |catalog| catalog.member(&owned)).await?;
            let Some(row) = row.filter(|row| row.state == State::Ready) else {
                return Ok(None);
            };
            let (member, release_id) = self.open_member(path, &row)?;
            if member.size() != row.size {
                // A stale row would report a size the reads cannot match.
                return Err(LibraryError::new(
                    false,
                    format!(
                        "{path}: catalogue size {} differs from the layout's {}",
                        row.size,
                        member.size()
                    ),
                ));
            }
            Ok(Some(self.reader(
                member,
                row.size,
                Some(row.id),
                release_id,
                None,
                path,
            )))
        })
    }
}

struct CatalogReader<S: ByteSource> {
    member: Arc<EngineMember<S>>,
    size: u64,
    /// The `members` row, for the auditor; `None` for a ready-tree file.
    member_id: Option<i64>,
    release_id: String,
    catalog: Catalog,
    active: Active,
    runtime: tokio::runtime::Handle,
    /// Holds a ready path on this member until the reader goes away.
    _pin: Option<PinGuard<S>>,
    /// A ready path's served path, binding and failure sink.
    ready: Option<(String, ReadyBinding, Arc<dyn ReadyFailureSink>)>,
    /// The stream board and this reader's served path.
    stream: Option<(Arc<StreamBoard>, String)>,
}

impl<S: ByteSource> FileReader for CatalogReader<S> {
    fn size(&self) -> u64 {
        self.size
    }

    fn read_at<'a>(
        &'a self,
        offset: u64,
        buf: &'a mut [u8],
    ) -> BoxFuture<'a, Result<usize, LibraryError>> {
        Box::pin(async move {
            if let Some((board, path)) = &self.stream {
                board.note_read(path, 0);
            }
            match self.member.read_at(offset, buf).await {
                Ok(read) => {
                    if let Some((board, path)) = &self.stream {
                        board.note_read(path, read as u64);
                    }
                    Ok(read)
                }
                Err(error) => {
                    log::warn!(
                        "nzbvfs-http: read title_id={} release={} offset={offset} len={} failed: {error}",
                        self.member_id
                            .map_or_else(|| "-".to_string(), |id| id.to_string()),
                        self.release_id,
                        buf.len()
                    );
                    if let Some(member_id) = self.member_id
                        && matches!(error, ReadError::Article(ArticleError::Missing { .. }))
                    {
                        // As the FUSE read does: a playback read that finds an
                        // article gone makes the title suspect for the auditor.
                        let now = nzbvfs_engine::audit::now_secs();
                        if let Err(mark) = self.catalog.mark_suspect(
                            member_id,
                            now,
                            "playback read: article missing",
                        ) {
                            log::warn!(
                                "nzbvfs-http: cannot mark title_id={member_id} suspect: {mark}"
                            );
                        }
                    }
                    if let Some((path, binding, sink)) = &self.ready
                        && let Some(reason) = ReadyFailureReason::of(&error)
                    {
                        sink.read_failed(ReadyReadFailure {
                            path: path.clone(),
                            binding: binding.clone(),
                            reason,
                            offset: Some(offset),
                            actual_size: None,
                            detail: error.to_string(),
                        });
                    }
                    let retryable = matches!(
                        error,
                        ReadError::Article(ArticleError::Timeout) | ReadError::RepairPending { .. }
                    );
                    Err(LibraryError::new(retryable, error.to_string()))
                }
            }
        })
    }
}

impl<S: ByteSource> Drop for CatalogReader<S> {
    fn drop(&mut self) {
        let last = {
            let mut active = self.active.lock().unwrap_or_else(PoisonError::into_inner);
            match active.get_mut(&self.release_id) {
                Some(count) if *count > 1 => {
                    *count -= 1;
                    false
                }
                Some(_) => {
                    active.remove(&self.release_id);
                    true
                }
                None => false,
            }
        };
        if last {
            let member = self.member.clone();
            let active = self.active.clone();
            let release_id = self.release_id.clone();
            self.runtime.spawn(async move {
                tokio::time::sleep(PREFETCH_GRACE).await;
                let idle = !active
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .contains_key(&release_id);
                if idle {
                    member.stop_prefetch();
                }
            });
        }
    }
}
