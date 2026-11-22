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
use std::time::Duration;

use nzbvfs_catalog::{Catalog, CatalogError, EntryKind, State};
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

/// The catalogue and engine, served the way the FUSE mount serves them.
pub struct CatalogLibrary<S: ByteSource> {
    catalog: Catalog,
    engine: Arc<Engine<S>>,
    runtime: tokio::runtime::Handle,
    active: Active,
}

impl<S: ByteSource> CatalogLibrary<S> {
    /// `runtime` is the runtime the engine's reads run on (the caller's own).
    pub fn new(catalog: Catalog, engine: Arc<Engine<S>>, runtime: tokio::runtime::Handle) -> Self {
        CatalogLibrary {
            catalog,
            engine,
            runtime,
            active: Active::default(),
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

fn kind_of(kind: EntryKind) -> Kind {
    match kind {
        EntryKind::File => Kind::File,
        EntryKind::Dir => Kind::Dir,
    }
}

impl<S: ByteSource> Library for CatalogLibrary<S> {
    fn stat<'a>(&'a self, path: &'a str) -> BoxFuture<'a, Result<Option<Entry>, LibraryError>> {
        Box::pin(async move {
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
            let path = path.to_string();
            let listing = self
                .blocking(move |catalog| catalog.list_dir(&path))
                .await?;
            Ok(listing.map(|entries| {
                entries
                    .into_iter()
                    .map(|entry| Entry {
                        name: entry.name,
                        path: entry.path,
                        kind: kind_of(entry.kind),
                        size: entry.size,
                        mtime: entry.mtime,
                    })
                    .collect()
            }))
        })
    }

    fn open<'a>(
        &'a self,
        path: &'a str,
    ) -> BoxFuture<'a, Result<Option<Box<dyn FileReader>>, LibraryError>> {
        Box::pin(async move {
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
            *self
                .active
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .entry(release_id.clone())
                .or_default() += 1;
            let reader: Box<dyn FileReader> = Box::new(CatalogReader {
                member,
                size: row.size,
                member_id: row.id,
                release_id,
                catalog: self.catalog.clone(),
                active: self.active.clone(),
                runtime: self.runtime.clone(),
            });
            Ok(Some(reader))
        })
    }
}

struct CatalogReader<S: ByteSource> {
    member: Arc<EngineMember<S>>,
    size: u64,
    member_id: i64,
    release_id: String,
    catalog: Catalog,
    active: Active,
    runtime: tokio::runtime::Handle,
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
            match self.member.read_at(offset, buf).await {
                Ok(read) => Ok(read),
                Err(error) => {
                    log::debug!(
                        "nzbvfs-http: read title_id={} release={} offset={offset} len={} failed: {error}",
                        self.member_id,
                        self.release_id,
                        buf.len()
                    );
                    if matches!(error, ReadError::Article(ArticleError::Missing { .. })) {
                        // As the FUSE read does: a playback read that finds an
                        // article gone makes the title suspect for the auditor.
                        let now = nzbvfs_engine::audit::now_secs();
                        if let Err(mark) = self.catalog.mark_suspect(
                            self.member_id,
                            now,
                            "playback read: article missing",
                        ) {
                            log::warn!(
                                "nzbvfs-http: cannot mark title_id={} suspect: {mark}",
                                self.member_id
                            );
                        }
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
