//! The `fuser::Filesystem` implementation over the catalogue.

use std::collections::{HashMap, HashSet};
use std::ffi::OsStr;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant, SystemTime};

use nzbvfs_article::viewer::{self, StreamTracker};

use fuser::{
    FileAttr, FileType, Filesystem, KernelConfig, ReplyAttr, ReplyCreate, ReplyData,
    ReplyDirectory, ReplyEmpty, ReplyEntry, ReplyOpen, ReplyStatfs, ReplyWrite, Request,
};
use nzbvfs_catalog::{Catalog, CatalogError, EntryKind, Stat, State};
use nzbvfs_engine::{ArticleError, ByteSource, Engine, Member as EngineMember, ReadError};

use crate::dispatch::{MetaPool, ReadPool};
use crate::mount::MountConfig;

/// A FUSE read slower than this is logged at `warn`.
const SLOW_READ: Duration = Duration::from_secs(5);

/// Default cache lifetime for directories and scratch files: they change when
/// a release lands or a write arrives, so the kernel revalidates them often.
/// Catalogue files use the much longer [`MountConfig::attr_ttl`].
pub const TTL: Duration = Duration::from_secs(1);

/// Default cache lifetime for catalogue file attributes and entries.
pub const DEFAULT_ATTR_TTL: Duration = Duration::from_secs(300);

/// Flags returned from `open` for a catalogue member: `FOPEN_KEEP_CACHE`, so
/// the kernel keeps the file's page cache across opens (WI-4488). Plex opens a
/// file many times to probe and scan it, and without this every open throws
/// the cached pages away.
///
/// A member's content can change under its path (a re-grab of the same
/// release replaces the row, a repair rewrites the layout), and the inode is
/// keyed by path, so it survives. Three guards stop stale pages being served:
///
/// 1. `FUSE_AUTO_INVAL_DATA` (requested in `init`): when the kernel refreshes
///    the attributes and sees a changed size *or mtime*, it drops the pages.
/// 2. [`KeepCacheTracker`]: `open` remembers a fingerprint of each member row
///    (id, size, mtime, layout). When the fingerprint differs from the last
///    open, that open is answered *without* `FOPEN_KEEP_CACHE`, which makes
///    the kernel drop the file's pages. This catches a same-size, same-mtime
///    replacement as well, and needs no notifier.
/// 3. Scratch files, which do change, are always opened without the flag.
///
/// Not covered: a replacement while a handle is held open and the attributes
/// are still cached; the open file keeps its old pages until the kernel
/// refreshes attributes (at most `attr_ttl`) or the file is re-opened. No
/// `notify_inval_inode` is sent, because the catalogue is changed by other
/// components with no hook into the mount.
const MEMBER_OPEN_FLAGS: u32 = fuser::consts::FOPEN_KEEP_CACHE;

/// Remembers the content fingerprint of each member path at its last open, so
/// an open after a replace or repair is answered without `FOPEN_KEEP_CACHE`.
#[derive(Default)]
struct KeepCacheTracker {
    seen: HashMap<String, u64>,
}

impl KeepCacheTracker {
    /// Flags for an open of `path` whose row has `fingerprint`: keep the cache
    /// unless this path was last opened with a different fingerprint.
    fn flags(&mut self, path: &str, fingerprint: u64) -> u32 {
        match self.seen.insert(path.to_string(), fingerprint) {
            Some(previous) if previous != fingerprint => 0,
            _ => MEMBER_OPEN_FLAGS,
        }
    }

    /// Forget `path` and everything below it, so `seen` stays bounded by the
    /// paths that currently exist (called when a path is unlinked, removed or
    /// renamed away).
    fn forget_subtree(&mut self, path: &str) {
        self.seen.retain(|seen, _| !within(seen, path));
    }
}

fn fingerprint_of(row: &nzbvfs_catalog::Member) -> u64 {
    use std::hash::{Hash, Hasher};
    let mut hasher = std::collections::hash_map::DefaultHasher::new();
    (row.id, row.size, row.mtime, &row.layout_json).hash(&mut hasher);
    hasher.finish()
}

const ROOT_INO: u64 = 1;
const FILE_MODE: u16 = 0o644;
const DIR_MODE: u16 = 0o755;
const BLOCK_SIZE: u32 = 4096;
/// One FUSE read is at most this many bytes. The kernel's own read requests
/// are much smaller; the cap only stops a malformed request from allocating
/// without bound.
const MAX_READ: u32 = 16 * 1024 * 1024;

/// Default readahead requested in FUSE_INIT: enough for a 1 MiB read to be
/// served as one kernel request. The kernel's own proposal is the ceiling; see
/// `init`, and `mount::set_bdi_read_ahead` for the other cap.
pub const DEFAULT_READ_AHEAD: u32 = 4 * 1024 * 1024;

/// The *arr apps validate a root folder by writing one of these files into it
/// and immediately unlinking it. They are the only names this mount accepts a
/// write for, the bytes live in memory only, and nothing is ever persisted.
const SCRATCH_NAMES: [&str; 3] = [
    "sonarr_write_test.txt",
    "radarr_write_test.txt",
    "prowlarr_write_test.txt",
];
/// Cap on a single scratch file, and on how many may exist at once.
const MAX_SCRATCH_BYTES: usize = 64 * 1024;
const MAX_SCRATCH_FILES: usize = 32;

/// An in-memory scratch file: a write probe, never a stored member.
struct Scratch {
    data: Vec<u8>,
    mtime: i64,
}

/// A handle is either a catalogue member or a scratch file.
enum Handle<S: ByteSource> {
    Member(OpenHandle<S>),
    Scratch(String),
}

struct OpenHandle<S: ByteSource> {
    member: Arc<EngineMember<S>>,
    release_id: String,
    /// The catalogue row, so a read that finds an article missing can mark it
    /// suspect for the auditor (WI-4450).
    member_id: i64,
    /// The release directory's name, the `release=` key on every log line.
    release_name: String,
    size: u64,
    mtime: i64,
    /// See [`KeepCacheTracker`].
    fingerprint: u64,
    /// Viewer-experience bookkeeping of this stream (WI-4514).
    stream: Arc<Mutex<StreamTracker>>,
    /// The status API's registry id, set by `open_inner`.
    stream_id: u64,
}

/// Whether a read ended because an article is gone from every server. Such a
/// read marks the member suspect for the auditor (WI-4450).
fn is_missing_article(error: &ReadError) -> bool {
    matches!(error, ReadError::Article(ArticleError::Missing { .. }))
}

/// Read-error mapping and the one-shot `EAGAIN` for a timed-out release/offset.
#[derive(Default)]
struct TimeoutGate {
    seen: HashSet<(String, u64)>,
}

impl TimeoutGate {
    fn errno(&mut self, release_id: &str, offset: u64, error: &ReadError) -> i32 {
        match error {
            ReadError::Article(ArticleError::Missing { .. }) => libc::EIO,
            ReadError::Article(ArticleError::Timeout) => {
                if self.seen.insert((release_id.to_string(), offset)) {
                    libc::EAGAIN
                } else {
                    libc::EIO
                }
            }
            ReadError::OutOfRange { .. } => libc::EINVAL,
            ReadError::RepairPending { .. } => libc::EIO,
            ReadError::Article(_)
            | ReadError::InvalidLayout { .. }
            | ReadError::Repair { .. }
            | ReadError::RepairNotCovered => libc::EIO,
        }
    }
}

/// Stable inode assignment for this mount. Inodes are derived from the path
/// (so the same catalogue row gets the same inode across mounts); collisions
/// are probed forward. A rename moves the existing assignment to the new path.
#[derive(Default)]
struct Inodes {
    by_path: HashMap<String, u64>,
    by_ino: HashMap<u64, String>,
}

impl Inodes {
    fn new() -> Self {
        let mut inodes = Inodes::default();
        inodes.by_path.insert("/".into(), ROOT_INO);
        inodes.by_ino.insert(ROOT_INO, "/".into());
        inodes
    }

    fn ino(&mut self, path: &str) -> u64 {
        if let Some(&ino) = self.by_path.get(path) {
            return ino;
        }
        if path == "/" {
            return ROOT_INO;
        }
        let mut candidate = path_hash(path);
        while self.by_ino.contains_key(&candidate) {
            candidate = candidate.wrapping_add(1);
            if candidate <= ROOT_INO {
                candidate = ROOT_INO + 1;
            }
        }
        self.by_path.insert(path.to_string(), candidate);
        self.by_ino.insert(candidate, path.to_string());
        candidate
    }

    fn path(&self, ino: u64) -> Option<&str> {
        self.by_ino.get(&ino).map(String::as_str)
    }

    fn remap_subtree(&mut self, from: &str, to: &str) {
        let moves: Vec<(String, u64)> = self
            .by_path
            .iter()
            .filter(|(path, _)| within(path, from))
            .map(|(path, ino)| (path.clone(), *ino))
            .collect();
        for (old, ino) in moves {
            self.by_path.remove(&old);
            self.by_ino.remove(&ino);
            let new = if old == from {
                to.to_string()
            } else {
                format!("{to}{}", &old[from.len()..])
            };
            self.by_path.insert(new.clone(), ino);
            self.by_ino.insert(ino, new);
        }
    }

    fn remove_subtree(&mut self, path: &str) {
        let removed: Vec<(String, u64)> = self
            .by_path
            .iter()
            .filter(|(current, _)| within(current, path))
            .map(|(current, ino)| (current.clone(), *ino))
            .collect();
        for (current, ino) in removed {
            self.by_path.remove(&current);
            self.by_ino.remove(&ino);
        }
    }
}

/// Free and total space of the filesystem that backs this mount.
///
/// The mount holds no bytes of its own: a release's data stays on the provider
/// and only decoded segments land on disk, in the cache directory. Reporting
/// the cache's filesystem is therefore the honest limit on what this mount can
/// consume, and an import (a rename) consumes nothing at all.
///
/// It must not be zero: the *arr apps read `statfs` before grabbing and refuse
/// every release when the destination reports no free space ("Importing after
/// download will exceed available disk space"), so a zeroed reply makes the
/// mount unusable as an import root no matter how much room the host has.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Space {
    /// Total blocks, in `frsize` units.
    blocks: u64,
    /// Free blocks, in `frsize` units.
    bfree: u64,
    /// Blocks available to an unprivileged writer, in `frsize` units.
    bavail: u64,
    /// Inodes in the filesystem.
    files: u64,
    /// Free inodes.
    ffree: u64,
    /// Block size `statfs` counts in.
    frsize: u32,
}

impl Space {
    /// A reply that says nothing at all, for a backing path that cannot be
    /// measured. Only reached when `statvfs` itself fails.
    const UNKNOWN: Space = Space {
        blocks: 0,
        bfree: 0,
        bavail: 0,
        files: 0,
        ffree: 0,
        frsize: BLOCK_SIZE,
    };

    /// Measure `path`'s filesystem.
    ///
    /// `f_blocks` and friends are already counted in `f_frsize` units, so they
    /// are passed through as they are and `f_frsize` becomes the block size;
    /// mixing the two would report the size wrong by that factor.
    fn of(path: &std::path::Path) -> Option<Space> {
        use std::os::unix::ffi::OsStrExt;

        let c_path = std::ffi::CString::new(path.as_os_str().as_bytes()).ok()?;
        // SAFETY: `statvfs` writes only into `buf`, which is a correctly sized,
        // fully owned `libc::statvfs`, and `c_path` outlives the call.
        let mut buf: libc::statvfs = unsafe { std::mem::zeroed() };
        if unsafe { libc::statvfs(c_path.as_ptr(), &mut buf) } != 0 {
            return None;
        }
        let frsize = if buf.f_frsize > 0 {
            buf.f_frsize
        } else {
            buf.f_bsize
        };
        Some(Space {
            blocks: buf.f_blocks as u64,
            bfree: buf.f_bfree as u64,
            bavail: buf.f_bavail as u64,
            files: buf.f_files as u64,
            ffree: buf.f_ffree as u64,
            frsize: frsize.clamp(1, u32::MAX as u64) as u32,
        })
    }
}

/// Read-only catalogue filesystem.
///
/// Construct it with [`FuseFs::new`] and hand it to `fuser::mount2` or, as
/// [`mount`](crate::mount) does, to a `Session` so signals can unmount it.
pub struct FuseFs<S: ByteSource> {
    inner: Arc<Inner<S>>,
    /// Metadata workers (WI-4488). `None` runs every request inline on the
    /// session thread, the pre-4488 behaviour (`threads = 1`).
    meta: Option<MetaPool>,
}

/// Everything a request needs, shared between the session thread and the
/// metadata workers. Each mutable piece has its own lock, and no lock is held
/// across a catalogue or engine call, so a slow `stat` never blocks another
/// request on the mount's own state.
struct Inner<S: ByteSource> {
    catalog: Catalog,
    engine: Arc<Engine<S>>,
    config: MountConfig,
    /// Member reads run here, off the session thread (WI-4442).
    reads: ReadPool,
    handles: Mutex<HashMap<u64, Handle<S>>>,
    next_fh: AtomicU64,
    inodes: Mutex<Inodes>,
    /// Shared with the read tasks, which map their own errors.
    timeouts: Arc<Mutex<TimeoutGate>>,
    scratch: Mutex<HashMap<String, Scratch>>,
    keep_cache: Mutex<KeepCacheTracker>,
}

/// Lock `mutex`, carrying on with the data if a panicking request poisoned it:
/// the maps stay structurally valid, and one panic must not wedge the mount.
fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

impl<S: ByteSource> FuseFs<S> {
    /// Build the filesystem. `runtime` drives `Engine::read_at`; the caller
    /// keeps its runtime alive for the life of the mount. Member reads are
    /// spawned on it and answered from their task, at most
    /// `config.max_reads` at a time, so the session thread never waits on
    /// the provider. With `config.threads > 1`, `lookup`, `getattr`, `readdir`
    /// and `open` run on that many worker threads too.
    pub fn new(
        catalog: Catalog,
        engine: Arc<Engine<S>>,
        config: MountConfig,
        runtime: tokio::runtime::Handle,
    ) -> Self {
        let reads = ReadPool::new(runtime, config.max_reads);
        let meta = (config.threads > 1).then(|| MetaPool::new(config.threads));
        FuseFs {
            inner: Arc::new(Inner {
                catalog,
                engine,
                config,
                reads,
                handles: Mutex::new(HashMap::new()),
                next_fh: AtomicU64::new(1),
                inodes: Mutex::new(Inodes::new()),
                timeouts: Arc::new(Mutex::new(TimeoutGate::default())),
                scratch: Mutex::new(HashMap::new()),
                keep_cache: Mutex::new(KeepCacheTracker::default()),
            }),
            meta,
        }
    }
}

impl<S: ByteSource> Inner<S> {
    fn handles(&self) -> MutexGuard<'_, HashMap<u64, Handle<S>>> {
        lock(&self.handles)
    }

    fn inodes(&self) -> MutexGuard<'_, Inodes> {
        lock(&self.inodes)
    }

    fn scratch(&self) -> MutexGuard<'_, HashMap<String, Scratch>> {
        lock(&self.scratch)
    }

    fn path_of(&self, ino: u64) -> Option<String> {
        self.inodes().path(ino).map(str::to_string)
    }

    fn ino_of(&self, path: &str) -> u64 {
        self.inodes().ino(path)
    }

    /// Space to report from `statfs`, measured from the backing directory.
    ///
    /// A path that cannot be measured (deleted cache, a directory the process
    /// may not stat) yields [`Space::UNKNOWN`] rather than a guess: a wrong
    /// non-zero number would let a grab through that the host cannot store.
    fn backing_space(&self) -> Space {
        self.config
            .space_path()
            .and_then(Space::of)
            .unwrap_or(Space::UNKNOWN)
    }

    fn alloc_fh(&self) -> u64 {
        loop {
            let fh = self.next_fh.fetch_add(1, Ordering::Relaxed);
            if fh != 0 {
                return fh;
            }
        }
    }

    fn child_path(&self, parent: u64, name: &OsStr) -> Result<String, i32> {
        let parent = self.path_of(parent).ok_or(libc::ENOENT)?;
        let name = name.to_str().ok_or(libc::EINVAL)?;
        if name.is_empty() || name == "." || name == ".." || name.contains('/') {
            return Err(libc::EINVAL);
        }
        if parent == "/" {
            Ok(format!("/{name}"))
        } else {
            Ok(format!("{parent}/{name}"))
        }
    }

    fn attr(&self, stat: &Stat) -> FileAttr {
        let ino = self.ino_of(&stat.path);
        attr_from_stat(stat, ino, &self.config)
    }

    fn scratch_allowed(name: &str) -> bool {
        SCRATCH_NAMES.contains(&name)
    }

    fn scratch_attr(&self, path: &str) -> Option<FileAttr> {
        let (size, mtime) = {
            let scratch = self.scratch();
            let file = scratch.get(path)?;
            (file.data.len() as u64, file.mtime)
        };
        let stat = Stat {
            path: path.to_string(),
            kind: EntryKind::File,
            size,
            mtime,
        };
        let ino = self.ino_of(path);
        Some(attr_from_stat(&stat, ino, &self.config))
    }

    /// The attributes of `path` and how long the kernel may cache them.
    ///
    /// A catalogue file never changes in place (its size and mtime are fixed
    /// at intake and a rename moves the row), so it gets the long
    /// `attr_ttl`. Directories change when a release lands beneath them, and
    /// scratch files change under a write: both get the short `dir_ttl`.
    fn attr_for_path(&self, path: &str) -> Result<(FileAttr, Duration), i32> {
        if let Some(attr) = self.scratch_attr(path) {
            return Ok((attr, self.config.dir_ttl));
        }
        let stat = self
            .catalog
            .stat(path)
            .map_err(|error| catalog_errno(&error))?
            .ok_or(libc::ENOENT)?;
        Ok((self.attr(&stat), self.config.ttl_for(stat.kind)))
    }

    fn open_member(&self, path: &str) -> Result<OpenHandle<S>, i32> {
        let row = self
            .catalog
            .member(path)
            .map_err(|error| catalog_errno(&error))?
            .ok_or(libc::ENOENT)?;
        if row.state != State::Ready {
            return Err(libc::ENOENT);
        }
        let layout = row
            .layout()
            .map_err(|error| {
                log::debug!(
                    "nzbvfs: open title_id={} release={}: stored layout is unreadable: {error}",
                    row.id,
                    row.release()
                );
                libc::EIO
            })?
            .ok_or(libc::EIO)?;
        let release_id = row.sab_nzo_id.clone().unwrap_or_else(|| row.path.clone());
        // A stored layout carries no key: an encrypted release is unlocked
        // from the password in the NZB blob the same row already holds. Parsing
        // the NZB is only needed the first time; an open release is already
        // keyed.
        let password = if self.engine.is_open(&release_id) {
            None
        } else {
            nzbvfs_engine::nzb_password(&row.nzb_blob)
        };
        let release = self
            .engine
            .reopen_named(&release_id, &row.release(), layout, password.as_deref())
            .map_err(|error| {
                log::debug!(
                    "nzbvfs: open title_id={} release={}: reopen failed: {error}",
                    row.id,
                    row.release()
                );
                libc::EIO
            })?;
        let index = usize::try_from(row.member_index).map_err(|_| libc::EIO)?;
        let member = release.member(index).cloned().ok_or(libc::EIO)?;
        // The size a reader sees is the decoded length the layout resolved at
        // open. A catalogue row that disagrees is stale: refuse it rather
        // than report a size the reads cannot match (a clipped or hung
        // client).
        if member.size() != row.size {
            log::error!(
                "nzbvfs: open title_id={}: catalogue size {} differs from the layout's {}",
                row.id,
                row.size,
                member.size()
            );
            return Err(libc::EIO);
        }
        let handle = OpenHandle {
            member,
            release_id,
            member_id: row.id,
            release_name: row.release(),
            size: row.size,
            mtime: row.mtime,
            fingerprint: fingerprint_of(&row),
            stream: Arc::new(Mutex::new(StreamTracker::open(
                viewer::global(),
                Instant::now(),
            ))),
            stream_id: 0,
        };
        Ok(handle)
    }
}

// The method signatures mirror `fuser::Filesystem`'s, which the lint cannot see.
#[allow(clippy::too_many_arguments)]
impl<S: ByteSource + 'static> Inner<S> {
    pub(crate) fn lookup(&self, parent: u64, name: &OsStr, reply: ReplyEntry) {
        let path = match self.child_path(parent, name) {
            Ok(path) => path,
            Err(errno) => return reply.error(errno),
        };
        match self.attr_for_path(&path) {
            Ok((attr, ttl)) => reply.entry(&ttl, &attr, 0),
            Err(errno) => reply.error(errno),
        }
    }

    pub(crate) fn getattr(&self, ino: u64, fh: Option<u64>, reply: ReplyAttr) {
        if let Some(fh) = fh {
            // Copy what the answer needs out of the handle table first, so the
            // lock is not held while the scratch map and inode map are taken.
            let open = match self.handles().get(&fh) {
                Some(Handle::Member(handle)) => {
                    Some(Ok(open_handle_attr(handle, ino, &self.config)))
                }
                Some(Handle::Scratch(path)) => Some(Err(path.clone())),
                None => None,
            };
            match open {
                Some(Ok(attr)) => return reply.attr(&self.config.attr_ttl, &attr),
                Some(Err(path)) => {
                    return match self.scratch_attr(&path) {
                        Some(attr) => reply.attr(&self.config.dir_ttl, &attr),
                        None => reply.error(libc::ENOENT),
                    };
                }
                None => {}
            }
        }
        let path = match self.path_of(ino) {
            Some(path) => path,
            None => return reply.error(libc::ENOENT),
        };
        match self.attr_for_path(&path) {
            Ok((attr, ttl)) => reply.attr(&ttl, &attr),
            Err(errno) => reply.error(errno),
        }
    }

    pub(crate) fn readdir(&self, ino: u64, _fh: u64, offset: i64, mut reply: ReplyDirectory) {
        let path = match self.path_of(ino) {
            Some(path) => path,
            None => return reply.error(libc::ENOENT),
        };
        let entries = match self.catalog.list_dir(&path) {
            Ok(Some(entries)) => entries,
            Ok(None) => return reply.error(libc::ENOTDIR),
            Err(error) => return reply.error(catalog_errno(&error)),
        };
        let parent_path = match parent_of(&path) {
            Some(parent) => parent.to_string(),
            None => path.clone(),
        };
        let parent_ino = self.ino_of(&parent_path);

        let mut all = Vec::with_capacity(entries.len() + 2);
        all.push((".".to_string(), ino, FileType::Directory));
        all.push(("..".to_string(), parent_ino, FileType::Directory));
        for entry in entries {
            let kind = match entry.kind {
                EntryKind::File => FileType::RegularFile,
                EntryKind::Dir => FileType::Directory,
            };
            let entry_ino = self.ino_of(&entry.path);
            all.push((entry.name, entry_ino, kind));
        }
        let scratch: Vec<String> = self
            .scratch()
            .keys()
            .filter(|candidate| parent_of(candidate) == Some(path.as_str()))
            .filter_map(|candidate| candidate.rsplit('/').next().map(str::to_string))
            .collect();
        for name in scratch {
            let child = if path == "/" {
                format!("/{name}")
            } else {
                format!("{path}/{name}")
            };
            let entry_ino = self.ino_of(&child);
            all.push((name, entry_ino, FileType::RegularFile));
        }

        let start = usize::try_from(offset).unwrap_or(0);
        for (index, (name, entry_ino, kind)) in all.iter().enumerate().skip(start) {
            let next = i64::try_from(index + 1).unwrap_or(i64::MAX);
            if reply.add(*entry_ino, next, *kind, name) {
                break;
            }
        }
        reply.ok();
    }

    pub(crate) fn open(&self, ino: u64, flags: i32, client: (u32, u32), reply: ReplyOpen) {
        match self.open_inner(ino, flags, client) {
            Ok((fh, open_flags)) => reply.opened(fh, open_flags),
            Err(errno) => reply.error(errno),
        }
    }

    /// What `open` replies with: the handle and the `FOPEN_*` flags. Split from
    /// `open` so tests can check the flags without a FUSE reply.
    fn open_inner(&self, ino: u64, flags: i32, client: (u32, u32)) -> Result<(u64, u32), i32> {
        let path = self.path_of(ino).ok_or(libc::ENOENT)?;
        let is_scratch = {
            let mut scratch = self.scratch();
            match scratch.get_mut(&path) {
                Some(file) => {
                    if flags & libc::O_TRUNC != 0 {
                        file.data.clear();
                        file.mtime = unix_now();
                    }
                    true
                }
                None => false,
            }
        };
        if is_scratch {
            let fh = self.alloc_fh();
            self.handles().insert(fh, Handle::Scratch(path));
            return Ok((fh, 0));
        }
        if flags & libc::O_ACCMODE != libc::O_RDONLY {
            return Err(libc::EROFS);
        }
        let mut handle = self.open_member(&path)?;
        handle.stream_id = viewer::streams().register(
            viewer::StreamMeta {
                title: handle.release_name.clone(),
                path: path.clone(),
                pid: client.0,
                uid: client.1,
                started_at: unix_now(),
            },
            &handle.stream,
        );
        let open_flags = lock(&self.keep_cache).flags(&path, handle.fingerprint);
        let fh = self.alloc_fh();
        self.handles().insert(fh, Handle::Member(handle));
        Ok((fh, open_flags))
    }

    pub(crate) fn read(
        &self,
        _ino: u64,
        fh: u64,
        offset: i64,
        size: u32,
        _flags: i32,
        _lock_owner: Option<u64>,
        reply: ReplyData,
    ) {
        let scratch_path = match self.handles().get(&fh) {
            Some(Handle::Scratch(path)) => Some(path.clone()),
            _ => None,
        };
        if let Some(path) = scratch_path {
            let data = match self.scratch().get(&path) {
                Some(file) => file.data.clone(),
                None => return reply.error(libc::ENOENT),
            };
            let offset = match usize::try_from(offset) {
                Ok(offset) => offset,
                Err(_) => return reply.error(libc::EINVAL),
            };
            if offset >= data.len() {
                return reply.data(&[]);
            }
            let end = offset.saturating_add(size as usize).min(data.len());
            return reply.data(&data[offset..end]);
        }
        let (member, release_id, member_id, release_name, stream) = {
            let handles = self.handles();
            let Some(Handle::Member(handle)) = handles.get(&fh) else {
                log::debug!("nzbvfs: read fh={fh} offset={offset}: unknown handle");
                return reply.error(libc::EBADF);
            };
            (
                handle.member.clone(),
                handle.release_id.clone(),
                handle.member_id,
                handle.release_name.clone(),
                handle.stream.clone(),
            )
        };
        let catalog = self.catalog.clone();
        let offset = match u64::try_from(offset) {
            Ok(offset) => offset,
            Err(_) => {
                log::debug!(
                    "nzbvfs: read title_id={member_id} release={release_name} offset={offset}: negative offset"
                );
                return reply.error(libc::EINVAL);
            }
        };
        if size > MAX_READ {
            log::debug!(
                "nzbvfs: read title_id={member_id} release={release_name} offset={offset} len={size}: request too large"
            );
            return reply.error(libc::EINVAL);
        }
        let timeouts = self.timeouts.clone();
        lock(&stream).read_begun(offset, u64::from(size), Instant::now());
        self.reads.dispatch_traced(
            member,
            offset,
            size,
            self.config.read_timeout,
            move |outcome, elapsed, timing| {
                if elapsed >= SLOW_READ {
                    log::warn!(
                        "nzbvfs: slow read title_id={member_id} release={release_name} offset={offset} len={size} took {elapsed:?} ok={}",
                        outcome.is_ok()
                    );
                } else {
                    log::trace!(
                        "nzbvfs: read title_id={member_id} release={release_name} offset={offset} len={size} took {elapsed:?}"
                    );
                }
                match outcome {
                    Ok(data) => {
                        lock(&stream).read_served(
                            viewer::global(),
                            data.len() as u64,
                            Instant::now(),
                        );
                        reply.data(&data)
                    }
                    Err(error) => {
                        lock(&stream).read_failed();
                        log::warn!(
                            "nzbvfs: read title_id={member_id} release={release_name} offset={offset} len={size} failed (EIO to the player): {error} ({}, total={elapsed:?})",
                            timing.describe()
                        );
                        if is_missing_article(&error) {
                            // A playback read found an article gone: the title
                            // is suspect and due for a full audit now (WI-4450).
                            let now = nzbvfs_engine::audit::now_secs();
                            if let Err(mark) =
                                catalog.mark_suspect(member_id, now, "playback read: article missing")
                            {
                                log::warn!(
                                    "nzbvfs: cannot mark title_id={member_id} release={release_name} suspect: {mark}"
                                );
                            }
                        }
                        let errno = match timeouts.lock() {
                            Ok(mut gate) => gate.errno(&release_id, offset, &error),
                            Err(_) => libc::EIO,
                        };
                        reply.error(errno);
                    }
                }
            },
        );
    }

    pub(crate) fn release(
        &self,
        _ino: u64,
        fh: u64,
        _flags: i32,
        _lock_owner: Option<u64>,
        _flush: bool,
        reply: ReplyEmpty,
    ) {
        let closed = self.handles().remove(&fh);
        if let Some(Handle::Member(closed)) = closed {
            lock(&closed.stream).close(viewer::global(), Instant::now());
            viewer::streams().unregister(closed.stream_id);
            // Members of one release can share volumes, so the release's
            // readahead stops only once no open handle reads any of it.
            let still_read = self.handles().values().any(|handle| {
                matches!(handle, Handle::Member(open) if open.release_id == closed.release_id)
            });
            if !still_read {
                closed.member.stop_prefetch();
            }
        }
        reply.ok();
    }

    pub(crate) fn rename(
        &self,
        parent: u64,
        name: &OsStr,
        newparent: u64,
        newname: &OsStr,
        _flags: u32,
        reply: ReplyEmpty,
    ) {
        let from = match self.child_path(parent, name) {
            Ok(path) => path,
            Err(errno) => return reply.error(errno),
        };
        // The kernel returns EXDEV before FUSE for a destination on another
        // mount. If a destination inode is not one this mount handed out, it is
        // outside the mount as far as we can tell: refuse it the same way.
        let Some(new_parent_path) = self.path_of(newparent) else {
            return reply.error(libc::EXDEV);
        };
        let to = match self.child_path(newparent, newname) {
            Ok(path) => path,
            Err(errno) => return reply.error(errno),
        };
        if !new_parent_path.starts_with('/') || to == "/" {
            return reply.error(libc::EXDEV);
        }
        match self.catalog.rename(&from, &to) {
            Ok(()) => {
                self.inodes().remap_subtree(&from, &to);
                lock(&self.keep_cache).forget_subtree(&from);
                reply.ok();
            }
            Err(error) => reply.error(catalog_errno(&error)),
        }
    }

    pub(crate) fn mkdir(
        &self,
        parent: u64,
        name: &OsStr,
        _mode: u32,
        _umask: u32,
        reply: ReplyEntry,
    ) {
        let path = match self.child_path(parent, name) {
            Ok(path) => path,
            Err(errno) => return reply.error(errno),
        };
        let now = unix_now();
        if let Err(error) = self.catalog.mkdir(&path, now) {
            return reply.error(catalog_errno(&error));
        }
        match self.attr_for_path(&path) {
            Ok((attr, ttl)) => reply.entry(&ttl, &attr, 0),
            Err(errno) => reply.error(errno),
        }
    }

    pub(crate) fn unlink(&self, parent: u64, name: &OsStr, reply: ReplyEmpty) {
        let path = match self.child_path(parent, name) {
            Ok(path) => path,
            Err(errno) => return reply.error(errno),
        };
        if self.scratch().remove(&path).is_some() {
            self.inodes().remove_subtree(&path);
            return reply.ok();
        }
        match self.catalog.unlink(&path) {
            Ok(()) => {
                self.inodes().remove_subtree(&path);
                lock(&self.keep_cache).forget_subtree(&path);
                reply.ok();
            }
            Err(error) => reply.error(catalog_errno(&error)),
        }
    }

    pub(crate) fn rmdir(&self, parent: u64, name: &OsStr, reply: ReplyEmpty) {
        let path = match self.child_path(parent, name) {
            Ok(path) => path,
            Err(errno) => return reply.error(errno),
        };
        match self.catalog.rmdir(&path) {
            Ok(()) => {
                self.inodes().remove_subtree(&path);
                lock(&self.keep_cache).forget_subtree(&path);
                reply.ok();
            }
            Err(error) => reply.error(catalog_errno(&error)),
        }
    }

    pub(crate) fn write(
        &self,
        _ino: u64,
        fh: u64,
        offset: i64,
        data: &[u8],
        _write_flags: u32,
        _flags: i32,
        _lock_owner: Option<u64>,
        reply: ReplyWrite,
    ) {
        let path = match self.handles().get(&fh) {
            Some(Handle::Scratch(path)) => path.clone(),
            Some(Handle::Member(_)) => return reply.error(libc::EROFS),
            None => return reply.error(libc::EBADF),
        };
        let offset = match usize::try_from(offset) {
            Ok(offset) => offset,
            Err(_) => return reply.error(libc::EINVAL),
        };
        let end = offset.saturating_add(data.len());
        if end > MAX_SCRATCH_BYTES {
            return reply.error(libc::EFBIG);
        }
        let mut scratch = self.scratch();
        let Some(file) = scratch.get_mut(&path) else {
            return reply.error(libc::ENOENT);
        };
        if file.data.len() < end {
            file.data.resize(end, 0);
        }
        file.data[offset..end].copy_from_slice(data);
        file.mtime = unix_now();
        reply.written(data.len() as u32);
    }

    pub(crate) fn create(
        &self,
        parent: u64,
        name: &OsStr,
        _mode: u32,
        _umask: u32,
        _flags: i32,
        reply: ReplyCreate,
    ) {
        let Some(name_str) = name.to_str() else {
            return reply.error(libc::EINVAL);
        };
        if !Self::scratch_allowed(name_str) || self.scratch().len() >= MAX_SCRATCH_FILES {
            return reply.error(libc::EROFS);
        }
        let path = match self.child_path(parent, name) {
            Ok(path) => path,
            Err(errno) => return reply.error(errno),
        };
        let Some(parent_path) = parent_of(&path).map(str::to_string) else {
            return reply.error(libc::EINVAL);
        };
        match self.catalog.stat(&parent_path) {
            Ok(Some(stat)) if stat.kind == EntryKind::Dir => {}
            Ok(_) => return reply.error(libc::ENOENT),
            Err(error) => return reply.error(catalog_errno(&error)),
        }
        self.scratch().insert(
            path.clone(),
            Scratch {
                data: Vec::new(),
                mtime: unix_now(),
            },
        );
        let fh = self.alloc_fh();
        self.handles().insert(fh, Handle::Scratch(path.clone()));
        match self.scratch_attr(&path) {
            Some(attr) => reply.created(&self.config.dir_ttl, &attr, 0, fh, 0),
            None => reply.error(libc::ENOENT),
        }
    }

    pub(crate) fn setattr(
        &self,
        ino: u64,
        _mode: Option<u32>,
        _uid: Option<u32>,
        _gid: Option<u32>,
        size: Option<u64>,
        _atime: Option<fuser::TimeOrNow>,
        _mtime: Option<fuser::TimeOrNow>,
        _ctime: Option<SystemTime>,
        _fh: Option<u64>,
        _crtime: Option<SystemTime>,
        _chgtime: Option<SystemTime>,
        _bkuptime: Option<SystemTime>,
        _flags: Option<u32>,
        reply: ReplyAttr,
    ) {
        let Some(path) = self.path_of(ino) else {
            return reply.error(libc::ENOENT);
        };
        if !self.scratch().contains_key(&path) {
            return reply.error(libc::EROFS);
        }
        if let Some(size) = size {
            let size = match usize::try_from(size) {
                Ok(size) if size <= MAX_SCRATCH_BYTES => size,
                _ => return reply.error(libc::EFBIG),
            };
            if let Some(file) = self.scratch().get_mut(&path) {
                file.data.resize(size, 0);
                file.mtime = unix_now();
            }
        }
        match self.scratch_attr(&path) {
            Some(attr) => reply.attr(&self.config.dir_ttl, &attr),
            None => reply.error(libc::ENOENT),
        }
    }

    pub(crate) fn access(&self, ino: u64, mask: i32, reply: ReplyEmpty) {
        if mask & libc::W_OK != 0 {
            let scratch = self
                .path_of(ino)
                .map(|path| self.scratch().contains_key(&path))
                .unwrap_or(false);
            if !scratch {
                return reply.error(libc::EROFS);
            }
        }
        if self.path_of(ino).is_none() {
            return reply.error(libc::ENOENT);
        }
        reply.ok();
    }

    pub(crate) fn flush(&self, _ino: u64, _fh: u64, _lock_owner: u64, reply: ReplyEmpty) {
        reply.ok();
    }

    pub(crate) fn fsync(&self, _ino: u64, _fh: u64, _datasync: bool, reply: ReplyEmpty) {
        reply.ok();
    }

    pub(crate) fn opendir(&self, _ino: u64, _flags: i32, reply: ReplyOpen) {
        reply.opened(0, 0);
    }

    pub(crate) fn releasedir(&self, _ino: u64, _fh: u64, _flags: i32, reply: ReplyEmpty) {
        reply.ok();
    }

    pub(crate) fn statfs(&self, _ino: u64, reply: ReplyStatfs) {
        let space = self.backing_space();
        reply.statfs(
            space.blocks,
            space.bfree,
            space.bavail,
            space.files,
            space.ffree,
            space.frsize,
            255,
            space.frsize,
        );
    }

    pub(crate) fn link(&self, _ino: u64, _newparent: u64, _newname: &OsStr, reply: ReplyEntry) {
        reply.error(libc::EROFS);
    }

    pub(crate) fn symlink(
        &self,
        _parent: u64,
        _link_name: &OsStr,
        _target: &std::path::Path,
        reply: ReplyEntry,
    ) {
        reply.error(libc::EROFS);
    }

    pub(crate) fn mknod(
        &self,
        _parent: u64,
        _name: &OsStr,
        _mode: u32,
        _umask: u32,
        _rdev: u32,
        reply: ReplyEntry,
    ) {
        reply.error(libc::EROFS);
    }
}

impl<S: ByteSource + 'static> FuseFs<S> {
    /// Run `job` on a metadata worker, or inline when `threads = 1`.
    fn spawn(&self, job: impl FnOnce(&Inner<S>) + Send + 'static) {
        match &self.meta {
            Some(pool) => {
                let inner = self.inner.clone();
                pool.execute(move || job(&inner));
            }
            None => job(&self.inner),
        }
    }
}

impl<S: ByteSource + 'static> Filesystem for FuseFs<S> {
    /// Let the kernel keep as many background (readahead) reads outstanding
    /// as the pool serves at once. fuser's default of 16, congested at 12,
    /// would leave a dozen streams about one readahead request each.
    fn init(&mut self, _req: &Request<'_>, config: &mut KernelConfig) -> Result<(), libc::c_int> {
        let wanted = u16::try_from(self.inner.config.max_reads)
            .unwrap_or(u16::MAX)
            .max(1);
        if let Err(nearest) = config.set_max_background(wanted) {
            let _ = config.set_max_background(nearest);
        }
        // Ask for a readahead window big enough for 1 MiB reads to stay whole.
        // fuser caps the request at the kernel's own proposal in FUSE_INIT
        // (`max_max_readahead`), and it derives `max_pages` from
        // max(max_write, max_readahead), so no separate page setter exists.
        // A refused value falls back to that ceiling, and the value that
        // settled is logged.
        // Drop cached pages when a refreshed attribute shows a new size or
        // mtime, which FOPEN_KEEP_CACHE alone would not (see MEMBER_OPEN_FLAGS).
        if let Err(missing) = config.add_capabilities(fuser::consts::FUSE_AUTO_INVAL_DATA) {
            log::warn!("nzbvfs: kernel lacks FUSE_AUTO_INVAL_DATA (missing {missing:#x})");
        }
        let requested = self.inner.config.read_ahead_bytes;
        let negotiated = match config.set_max_readahead(requested) {
            Ok(_) => requested,
            Err(nearest) => {
                let _ = config.set_max_readahead(nearest);
                nearest
            }
        };
        log::info!(
            "nzbvfs: FUSE init: max_readahead={negotiated} bytes (requested {requested}), max_background={wanted}"
        );
        Ok(())
    }

    fn lookup(&mut self, _req: &Request<'_>, parent: u64, name: &OsStr, reply: ReplyEntry) {
        let name = name.to_os_string();
        self.spawn(move |inner| inner.lookup(parent, &name, reply));
    }

    fn getattr(&mut self, _req: &Request<'_>, ino: u64, fh: Option<u64>, reply: ReplyAttr) {
        self.spawn(move |inner| inner.getattr(ino, fh, reply));
    }

    fn readdir(
        &mut self,
        _req: &Request<'_>,
        ino: u64,
        fh: u64,
        offset: i64,
        reply: ReplyDirectory,
    ) {
        self.spawn(move |inner| inner.readdir(ino, fh, offset, reply));
    }

    fn open(&mut self, req: &Request<'_>, ino: u64, flags: i32, reply: ReplyOpen) {
        let client = (req.pid(), req.uid());
        self.spawn(move |inner| inner.open(ino, flags, client, reply));
    }

    fn read(
        &mut self,
        _req: &Request<'_>,
        ino: u64,
        fh: u64,
        offset: i64,
        size: u32,
        flags: i32,
        lock_owner: Option<u64>,
        reply: ReplyData,
    ) {
        self.inner
            .read(ino, fh, offset, size, flags, lock_owner, reply);
    }

    fn release(
        &mut self,
        _req: &Request<'_>,
        ino: u64,
        fh: u64,
        flags: i32,
        lock_owner: Option<u64>,
        flush: bool,
        reply: ReplyEmpty,
    ) {
        self.inner.release(ino, fh, flags, lock_owner, flush, reply);
    }

    fn rename(
        &mut self,
        _req: &Request<'_>,
        parent: u64,
        name: &OsStr,
        newparent: u64,
        newname: &OsStr,
        flags: u32,
        reply: ReplyEmpty,
    ) {
        self.inner
            .rename(parent, name, newparent, newname, flags, reply);
    }

    fn mkdir(
        &mut self,
        _req: &Request<'_>,
        parent: u64,
        name: &OsStr,
        mode: u32,
        umask: u32,
        reply: ReplyEntry,
    ) {
        self.inner.mkdir(parent, name, mode, umask, reply);
    }

    fn unlink(&mut self, _req: &Request<'_>, parent: u64, name: &OsStr, reply: ReplyEmpty) {
        self.inner.unlink(parent, name, reply);
    }

    fn rmdir(&mut self, _req: &Request<'_>, parent: u64, name: &OsStr, reply: ReplyEmpty) {
        self.inner.rmdir(parent, name, reply);
    }

    fn write(
        &mut self,
        _req: &Request<'_>,
        ino: u64,
        fh: u64,
        offset: i64,
        data: &[u8],
        write_flags: u32,
        flags: i32,
        lock_owner: Option<u64>,
        reply: ReplyWrite,
    ) {
        self.inner
            .write(ino, fh, offset, data, write_flags, flags, lock_owner, reply);
    }

    fn create(
        &mut self,
        _req: &Request<'_>,
        parent: u64,
        name: &OsStr,
        mode: u32,
        umask: u32,
        flags: i32,
        reply: ReplyCreate,
    ) {
        self.inner.create(parent, name, mode, umask, flags, reply);
    }

    fn setattr(
        &mut self,
        _req: &Request<'_>,
        ino: u64,
        mode: Option<u32>,
        uid: Option<u32>,
        gid: Option<u32>,
        size: Option<u64>,
        atime: Option<fuser::TimeOrNow>,
        mtime: Option<fuser::TimeOrNow>,
        ctime: Option<SystemTime>,
        fh: Option<u64>,
        crtime: Option<SystemTime>,
        chgtime: Option<SystemTime>,
        bkuptime: Option<SystemTime>,
        flags: Option<u32>,
        reply: ReplyAttr,
    ) {
        self.inner.setattr(
            ino, mode, uid, gid, size, atime, mtime, ctime, fh, crtime, chgtime, bkuptime, flags,
            reply,
        );
    }

    fn access(&mut self, _req: &Request<'_>, ino: u64, mask: i32, reply: ReplyEmpty) {
        self.inner.access(ino, mask, reply);
    }

    fn flush(&mut self, _req: &Request<'_>, ino: u64, fh: u64, lock_owner: u64, reply: ReplyEmpty) {
        self.inner.flush(ino, fh, lock_owner, reply);
    }

    fn fsync(&mut self, _req: &Request<'_>, ino: u64, fh: u64, datasync: bool, reply: ReplyEmpty) {
        self.inner.fsync(ino, fh, datasync, reply);
    }

    fn opendir(&mut self, _req: &Request<'_>, ino: u64, flags: i32, reply: ReplyOpen) {
        self.inner.opendir(ino, flags, reply);
    }

    fn releasedir(&mut self, _req: &Request<'_>, ino: u64, fh: u64, flags: i32, reply: ReplyEmpty) {
        self.inner.releasedir(ino, fh, flags, reply);
    }

    fn statfs(&mut self, _req: &Request<'_>, ino: u64, reply: ReplyStatfs) {
        self.inner.statfs(ino, reply);
    }

    fn link(
        &mut self,
        _req: &Request<'_>,
        ino: u64,
        newparent: u64,
        newname: &OsStr,
        reply: ReplyEntry,
    ) {
        self.inner.link(ino, newparent, newname, reply);
    }

    fn symlink(
        &mut self,
        _req: &Request<'_>,
        parent: u64,
        link_name: &OsStr,
        target: &std::path::Path,
        reply: ReplyEntry,
    ) {
        self.inner.symlink(parent, link_name, target, reply);
    }

    fn mknod(
        &mut self,
        _req: &Request<'_>,
        parent: u64,
        name: &OsStr,
        mode: u32,
        umask: u32,
        rdev: u32,
        reply: ReplyEntry,
    ) {
        self.inner.mknod(parent, name, mode, umask, rdev, reply);
    }
}

fn attr_from_stat(stat: &Stat, ino: u64, config: &MountConfig) -> FileAttr {
    let (kind, perm) = match stat.kind {
        EntryKind::File => (FileType::RegularFile, FILE_MODE),
        EntryKind::Dir => (FileType::Directory, DIR_MODE),
    };
    let mtime = system_time(stat.mtime);
    FileAttr {
        ino,
        size: stat.size,
        blocks: stat.size.div_ceil(512),
        atime: mtime,
        mtime,
        ctime: mtime,
        crtime: mtime,
        kind,
        perm,
        nlink: if kind == FileType::Directory { 2 } else { 1 },
        uid: config.uid,
        gid: config.gid,
        rdev: 0,
        blksize: BLOCK_SIZE,
        flags: 0,
    }
}

fn open_handle_attr<S: ByteSource>(
    handle: &OpenHandle<S>,
    ino: u64,
    config: &MountConfig,
) -> FileAttr {
    attr_from_stat(
        &Stat {
            path: String::new(),
            kind: EntryKind::File,
            size: handle.size,
            mtime: handle.mtime,
        },
        ino,
        config,
    )
}

fn system_time(mtime: i64) -> SystemTime {
    let seconds = u64::try_from(mtime).unwrap_or(0);
    SystemTime::UNIX_EPOCH + Duration::from_secs(seconds)
}

fn unix_now() -> i64 {
    SystemTime::now()
        .duration_since(SystemTime::UNIX_EPOCH)
        .map(|duration| i64::try_from(duration.as_secs()).unwrap_or(i64::MAX))
        .unwrap_or(0)
}

fn parent_of(path: &str) -> Option<&str> {
    if path == "/" {
        return None;
    }
    match path.rfind('/') {
        Some(0) => Some("/"),
        Some(index) => Some(&path[..index]),
        None => None,
    }
}

fn within(path: &str, directory: &str) -> bool {
    if directory == "/" {
        return path.starts_with('/');
    }
    if path == directory {
        return true;
    }
    path.starts_with(directory) && path.as_bytes().get(directory.len()) == Some(&b'/')
}

fn path_hash(path: &str) -> u64 {
    let mut hash = 0xcbf2_9ce4_8422_2325u64;
    for byte in path.as_bytes() {
        hash ^= u64::from(*byte);
        hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
    }
    if hash <= ROOT_INO {
        hash + ROOT_INO + 1
    } else {
        hash
    }
}

fn catalog_errno(error: &CatalogError) -> i32 {
    match error {
        CatalogError::NotFound(_) => libc::ENOENT,
        CatalogError::AlreadyExists(_) => libc::EEXIST,
        CatalogError::NotADirectory(_) => libc::ENOTDIR,
        CatalogError::IsADirectory(_) => libc::EISDIR,
        CatalogError::NotEmpty(_) => libc::ENOTEMPTY,
        CatalogError::InvalidPath(_) => libc::EINVAL,
        CatalogError::InvalidTransition { .. } => libc::EINVAL,
        CatalogError::Sqlite(_)
        | CatalogError::Poisoned
        | CatalogError::Layout(_)
        | CatalogError::Corrupt(_)
        | CatalogError::SchemaTooNew { .. }
        | CatalogError::CandidatesDisabled
        | CatalogError::Candidate(_) => libc::EIO,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn inodes_are_stable_and_renames_move_them() {
        let mut inodes = Inodes::new();
        let first = inodes.ino("/complete/tv/Show/ep.mkv");
        assert_eq!(first, inodes.ino("/complete/tv/Show/ep.mkv"));
        assert_eq!(inodes.path(first), Some("/complete/tv/Show/ep.mkv"));

        inodes.remap_subtree("/complete/tv/Show", "/complete/tv/Other");
        assert_eq!(inodes.path(first), Some("/complete/tv/Other/ep.mkv"));
        assert_eq!(inodes.ino("/complete/tv/Other/ep.mkv"), first);
    }

    #[test]
    fn candidate_errors_map_to_eio() {
        assert_eq!(catalog_errno(&CatalogError::CandidatesDisabled), libc::EIO);
        assert_eq!(
            catalog_errno(&CatalogError::Candidate("slot 3".to_owned())),
            libc::EIO
        );
    }

    #[test]
    fn only_a_missing_article_marks_a_member_suspect() {
        let missing = ReadError::Article(ArticleError::Missing { tried: Vec::new() });
        assert!(is_missing_article(&missing));
        assert!(!is_missing_article(&ReadError::Article(
            ArticleError::Timeout
        )));
    }

    #[test]
    fn read_errors_map_per_the_design() {
        let mut gate = TimeoutGate::default();
        let timeout = ReadError::Article(ArticleError::Timeout);
        assert_eq!(gate.errno("release", 10, &timeout), libc::EAGAIN);
        assert_eq!(gate.errno("release", 10, &timeout), libc::EIO);
        assert_eq!(gate.errno("release", 20, &timeout), libc::EAGAIN);
        assert_eq!(
            gate.errno(
                "release",
                10,
                &ReadError::Article(ArticleError::Missing { tried: Vec::new() })
            ),
            libc::EIO
        );
        assert_eq!(
            gate.errno(
                "release",
                10,
                &ReadError::OutOfRange {
                    offset: 10,
                    len: 1,
                    size: 10
                }
            ),
            libc::EINVAL
        );
    }

    /// Catalogue members are opened with `FOPEN_KEEP_CACHE` and never with
    /// direct I/O, so the page cache survives re-opens.
    #[test]
    fn members_open_with_keep_cache() {
        assert_ne!(MEMBER_OPEN_FLAGS & fuser::consts::FOPEN_KEEP_CACHE, 0);
        assert_eq!(MEMBER_OPEN_FLAGS & fuser::consts::FOPEN_DIRECT_IO, 0);
    }

    /// A re-open of an unchanged member keeps the cache; the first open after a
    /// replace or repair (different fingerprint) does not, and the next one does.
    #[test]
    fn open_after_a_replace_drops_keep_cache_once() {
        let mut tracker = KeepCacheTracker::default();
        assert_eq!(tracker.flags("/a.mkv", 1), MEMBER_OPEN_FLAGS);
        assert_eq!(tracker.flags("/a.mkv", 1), MEMBER_OPEN_FLAGS);
        assert_eq!(tracker.flags("/a.mkv", 2), 0, "replaced row: no KEEP_CACHE");
        assert_eq!(tracker.flags("/a.mkv", 2), MEMBER_OPEN_FLAGS);
        assert_eq!(tracker.flags("/b.mkv", 9), MEMBER_OPEN_FLAGS);
    }

    #[test]
    fn tracker_forgets_a_path_and_what_is_below_it() {
        let mut tracker = KeepCacheTracker::default();
        tracker.flags("/d/a.mkv", 1);
        tracker.flags("/d/b.mkv", 1);
        tracker.flags("/dx/c.mkv", 1);
        tracker.forget_subtree("/d");
        assert_eq!(tracker.seen.len(), 1, "only /dx/c.mkv is left");
        tracker.forget_subtree("/dx/c.mkv");
        assert!(tracker.seen.is_empty());
    }

    fn plain_layout(size: u64) -> nzbvfs_engine::Layout {
        use nzbvfs_engine::{Chunk, Container, Layout, MemberLayout, SegmentRef, VolumeLayout};
        let mut layout = Layout::new(Container::Plain);
        layout.volumes.push(VolumeLayout {
            name: "a.mkv".into(),
            length: size,
            segments: vec![SegmentRef {
                message_id: "<seg@example>".into(),
                number: 1,
                encoded_bytes: size,
            }],
        });
        layout.members.push(MemberLayout {
            name: "a.mkv".into(),
            size,
            chunks: vec![Chunk {
                volume: 0,
                data_start: 0,
                len: size,
                iv: None,
            }],
        });
        layout
    }

    fn ready_member(catalog: &Catalog, path: &str, size: u64, mtime: i64) {
        let id = catalog
            .insert(&nzbvfs_catalog::NewMember::new(
                path,
                b"<nzb/>".to_vec(),
                0,
                size,
                mtime,
            ))
            .unwrap();
        catalog.mark_ready(id, &plain_layout(size), mtime).unwrap();
    }

    /// The real open path: a member opens with `FOPEN_KEEP_CACHE`, a re-open
    /// of the same row keeps it, and the first open after the row is replaced
    /// does not.
    #[tokio::test(flavor = "multi_thread", worker_threads = 1)]
    async fn open_replies_with_keep_cache_and_drops_it_after_a_replace() {
        use nzbvfs_article::{AtlasArticleSource, SourceConfig};
        let catalog = Catalog::open_in_memory().unwrap();
        catalog.mkdir("/complete", 1_700_000_000).unwrap();
        let path = "/complete/a.mkv";
        ready_member(&catalog, path, 100, 1_700_000_001);
        let source = Arc::new(AtlasArticleSource::with_config(
            &[],
            SourceConfig::default(),
        ));
        let engine = Arc::new(Engine::with_default_capacity(source));
        let mount_dir = tempfile::tempdir().unwrap();
        let fs = FuseFs::new(
            catalog.clone(),
            engine,
            MountConfig::new(mount_dir.path()),
            tokio::runtime::Handle::current(),
        );
        let inner = &fs.inner;
        let ino = inner.ino_of(path);
        let keep = fuser::consts::FOPEN_KEEP_CACHE;

        let (_, flags) = inner.open_inner(ino, libc::O_RDONLY, (0, 0)).unwrap();
        assert_eq!(flags & keep, keep, "first open sets KEEP_CACHE");
        let (_, flags) = inner.open_inner(ino, libc::O_RDONLY, (0, 0)).unwrap();
        assert_eq!(flags & keep, keep, "re-open of an unchanged row keeps it");

        // Replace the row the way a re-grab does: same path and size, new mtime.
        // (SQLite may reuse the rowid, so the id alone cannot be relied on.)
        catalog.unlink(path).unwrap();
        ready_member(&catalog, path, 100, 1_700_000_002);
        let (_, flags) = inner.open_inner(ino, libc::O_RDONLY, (0, 0)).unwrap();
        assert_eq!(flags & keep, 0, "first open after a replace drops it");
        let (_, flags) = inner.open_inner(ino, libc::O_RDONLY, (0, 0)).unwrap();
        assert_eq!(flags & keep, keep, "and the next open keeps it again");
    }

    /// WI-4486: a season pack's member sits under `Season 1/`, but the
    /// `release=` the log lines carry is the release's SAB name, not that folder.
    #[tokio::test(flavor = "multi_thread", worker_threads = 1)]
    async fn season_pack_member_reports_the_release_name_not_its_folder() {
        use nzbvfs_article::{AtlasArticleSource, SourceConfig};
        let catalog = Catalog::open_in_memory().unwrap();
        catalog.mkdir("/complete", 1_700_000_000).unwrap();
        let path = "/complete/Show.S01.Pack/Season 1/ep1.mkv";
        let id = catalog
            .insert(
                &nzbvfs_catalog::NewMember::new(path, b"<nzb/>".to_vec(), 0, 100, 1_700_000_001)
                    .with_sab_nzo_id("7".to_string())
                    .with_release_name("Show.S01.Pack"),
            )
            .unwrap();
        catalog
            .mark_ready(id, &plain_layout(100), 1_700_000_001)
            .unwrap();

        let source = Arc::new(AtlasArticleSource::with_config(
            &[],
            SourceConfig::default(),
        ));
        let engine = Arc::new(Engine::with_default_capacity(source));
        let mount_dir = tempfile::tempdir().unwrap();
        let fs = FuseFs::new(
            catalog.clone(),
            engine,
            MountConfig::new(mount_dir.path()),
            tokio::runtime::Handle::current(),
        );
        let handle = fs.inner.open_member(path).unwrap();
        assert_eq!(handle.release_name, "Show.S01.Pack");
    }

    /// WI-4499: the size getattr reports, the size an open handle reports and
    /// the bytes a reader gets to EOF are one number: the layout's exact
    /// decoded length, for plain, multi-part RAR and season-pack members.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn wi4499_getattr_and_open_sizes_equal_bytes_read_to_eof() {
        use nzbvfs_article::{AtlasArticleSource, SourceConfig};
        use nzbvfs_fixture::fixture::{FixtureKind, FixtureOptions, generate};
        use nzbvfs_fixture::nntp::{MockNntpServer, MockServerConfig};
        use nzbvfs_fixture::yenc::PostOptions;

        let tmp = tempfile::tempdir().unwrap();
        let catalog = Catalog::open_in_memory().unwrap();
        catalog.mkdir("/complete", 1_700_000_000).unwrap();
        let store = nzbvfs_fixture::article::ArticleStore::new();
        let mut expected: Vec<(String, Vec<u8>)> = Vec::new();
        let mut nzbs = Vec::new();
        for (episode, kind) in [FixtureKind::Plain, FixtureKind::Rar4, FixtureKind::Rar5]
            .into_iter()
            .enumerate()
        {
            let data: Vec<u8> = (0..(120 * 1024 + episode * 4099 + 13))
                .map(|n| (n.wrapping_mul(2_654_435_761).rotate_left(11) >> 7) as u8)
                .collect();
            let name = format!("S01E0{}.mkv", episode + 1);
            let dir = tmp.path().join(format!("e{episode}"));
            std::fs::create_dir_all(&dir).unwrap();
            let media = dir.join(&name);
            std::fs::write(&media, &data).unwrap();
            let fixture = generate(
                &media,
                &dir.join("fixture"),
                &FixtureOptions {
                    kinds: vec![kind],
                    post: PostOptions {
                        article_size: 40 * 1024,
                        ..Default::default()
                    },
                    ..Default::default()
                },
            )
            .unwrap();
            nzbs.push(nzbvfs_nzb::Nzb::open(&fixture.release(kind).unwrap().nzb).unwrap());
            // One server holds every episode's articles.
            for id in fixture.store.ids() {
                store.insert(fixture.store.get(&id).unwrap());
            }
            expected.push((name, data));
        }
        let server = MockNntpServer::start(store, MockServerConfig::default())
            .await
            .unwrap();
        let mut config =
            atlas::config::UsenetServer::new("127.0.0.1", "fixture", "fixture", server.port());
        config.ssl = Some(false);
        config.compress = Some(false);
        config.connections = Some(2);
        config.priority = 1;
        let source = Arc::new(AtlasArticleSource::with_config(
            &[config],
            SourceConfig::default(),
        ));
        let engine = Arc::new(Engine::with_default_capacity(source));
        for (episode, ((name, _), nzb)) in expected.iter().zip(&nzbs).enumerate() {
            let release = engine.open(&format!("ep{episode}"), nzb).await.unwrap();
            let id = catalog
                .insert(&nzbvfs_catalog::NewMember::new(
                    format!("/complete/Show.S01/Season 1/{name}"),
                    b"<nzb/>".to_vec(),
                    0,
                    1,
                    1_700_000_001,
                ))
                .unwrap();
            catalog
                .mark_ready(id, release.layout(), 1_700_000_001)
                .unwrap();
        }

        let mount_dir = tempfile::tempdir().unwrap();
        let fs = FuseFs::new(
            catalog.clone(),
            engine,
            MountConfig::new(mount_dir.path()),
            tokio::runtime::Handle::current(),
        );
        for (name, data) in &expected {
            let path = format!("/complete/Show.S01/Season 1/{name}");
            let (attr, _) = fs.inner.attr_for_path(&path).unwrap();
            assert_eq!(attr.size, data.len() as u64, "{name}: getattr size");
            let handle = fs.inner.open_member(&path).unwrap();
            assert_eq!(handle.size, data.len() as u64, "{name}: handle size");
            assert_eq!(handle.member.size(), handle.size, "{name}: layout size");
            let mut got = Vec::new();
            let mut buf = vec![0u8; 6007];
            loop {
                let read = handle
                    .member
                    .read_at(got.len() as u64, &mut buf)
                    .await
                    .unwrap();
                if read == 0 {
                    break;
                }
                got.extend_from_slice(&buf[..read]);
            }
            assert_eq!(got.len() as u64, attr.size, "{name}: bytes read == getattr");
            assert_eq!(&got, data, "{name}: bytes");
        }
    }

    #[test]
    fn fingerprint_changes_with_id_size_mtime_and_layout() {
        let row = nzbvfs_catalog::Member {
            id: 1,
            path: "/a".into(),
            nzb_blob: vec![],
            member_index: 0,
            size: 10,
            mtime: 5,
            layout_json: Some("{}".into()),
            state: State::Ready,
            sab_nzo_id: None,
            category: None,
            error: None,
            release_name: None,
            storage_dir: None,
        };
        let base = fingerprint_of(&row);
        for changed in [
            nzbvfs_catalog::Member {
                id: 2,
                ..row.clone()
            },
            nzbvfs_catalog::Member {
                size: 11,
                ..row.clone()
            },
            nzbvfs_catalog::Member {
                mtime: 6,
                ..row.clone()
            },
            nzbvfs_catalog::Member {
                layout_json: Some("{\"r\":1}".into()),
                ..row.clone()
            },
        ] {
            assert_ne!(fingerprint_of(&changed), base);
        }
        assert_eq!(fingerprint_of(&row.clone()), base);
    }

    /// Files get the long attribute TTL and directories the short one, so a
    /// new release shows up in a directory within `dir_ttl`.
    #[test]
    fn ttls_are_long_for_files_and_short_for_directories() {
        let mut config = MountConfig::new("/mnt/unused");
        assert_eq!(config.ttl_for(EntryKind::File), Duration::from_secs(300));
        assert_eq!(config.ttl_for(EntryKind::Dir), TTL);
        config.attr_ttl = Duration::from_secs(42);
        config.dir_ttl = Duration::from_millis(250);
        assert_eq!(config.ttl_for(EntryKind::File), Duration::from_secs(42));
        assert_eq!(config.ttl_for(EntryKind::Dir), Duration::from_millis(250));
    }

    #[test]
    fn within_respects_component_boundaries() {
        assert!(within("/tv/Show/ep.mkv", "/tv"));
        assert!(within("/tv", "/tv"));
        assert!(!within("/tvx/ep.mkv", "/tv"));
    }

    /// The reply the *arr apps read before grabbing must not be zero: a zero
    /// budget rejects every release.
    #[test]
    fn space_of_a_real_directory_is_non_zero() {
        let dir = tempfile::tempdir().unwrap();
        let space = Space::of(dir.path()).expect("statvfs a temp directory");
        assert!(space.blocks > 0, "total blocks: {}", space.blocks);
        assert!(space.bavail > 0, "available blocks: {}", space.bavail);
        assert!(space.frsize >= 512, "block size: {}", space.frsize);
        assert!(
            space.bavail <= space.blocks,
            "available {} exceeds total {}",
            space.bavail,
            space.blocks
        );
    }

    /// A path that does not exist is reported as unknown, never guessed.
    #[test]
    fn space_of_a_missing_path_is_none() {
        let dir = tempfile::tempdir().unwrap();
        assert!(Space::of(&dir.path().join("absent")).is_none());
    }

    /// The mount point reports the configured backing filesystem, not zeros.
    #[test]
    fn backing_space_uses_the_configured_path() {
        let mount = tempfile::tempdir().unwrap();
        let cache = tempfile::tempdir().unwrap();
        let mut config = MountConfig::new(mount.path());
        config.statfs_path = Some(cache.path().to_path_buf());
        assert_eq!(config.space_path(), Some(cache.path()));

        let mut fallback = MountConfig::new(mount.path());
        fallback.statfs_path = None;
        assert_eq!(fallback.space_path(), mount.path().parent());
    }
}
