use std::fs::{self, File, OpenOptions};
use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex, MutexGuard};
use std::thread::JoinHandle;

use bytes::Bytes;
use nzbvfs_article::{Decoded, MessageId, YencMeta};
use rusqlite::{Connection, OptionalExtension, params};

use crate::error::CacheError;
use crate::key::SegmentKey;
use crate::stats::CacheStats;

const MAGIC: &[u8; 4] = b"NZC1";
/// magic + id length + begin + end + payload CRC + crc_ok + payload length.
const HEADER_LEN: usize = 4 + 4 + 8 + 8 + 4 + 1 + 8;
const INDEX_FILE: &str = "index.sqlite";
const TMP_DIR: &str = "tmp";

/// Where the cache lives and how many bytes it may hold.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CacheConfig {
    pub root: PathBuf,
    pub budget_bytes: u64,
}

impl CacheConfig {
    pub fn new(root: impl Into<PathBuf>, budget_bytes: u64) -> Self {
        CacheConfig {
            root: root.into(),
            budget_bytes,
        }
    }
}

// The store does sync sqlite and fs work and is called from async code. That
// is accepted for MVP1 (gh#24 N3). Move it to spawn_blocking if the reactor
// shows stalls under load.

/// A durable store of decoded segments.
///
/// Every operation is synchronous: the files are small, the index is local,
/// and the fetcher runs them beside the network wait rather than on the
/// reactor's hot path. Eviction is the exception: a write that leaves the
/// index over budget only wakes the evictor thread, which trims the store
/// beside the read path instead of on it.
pub struct SegmentCache {
    shared: Arc<Shared>,
    evictor: Option<JoinHandle<()>>,
}

struct Shared {
    root: PathBuf,
    tmp: PathBuf,
    budget: u64,
    inner: Mutex<Inner>,
    temp_seq: AtomicU64,
    hits: AtomicU64,
    misses: AtomicU64,
    evictions: AtomicU64,
    evicted_bytes: AtomicU64,
    read_errors: AtomicU64,
    write_errors: AtomicU64,
    evict_errors: AtomicU64,
    signal: Mutex<Signal>,
    wake: Condvar,
}

#[derive(Default)]
struct Signal {
    /// A write left the index over budget and the evictor has not seen it.
    pending: bool,
    shutdown: bool,
    /// Tests hold the evictor here to prove the read path never evicts.
    held: bool,
}

struct Inner {
    conn: Connection,
    used: u64,
    access_seq: u64,
}

struct Row {
    message_id: String,
    begin: u64,
    end: u64,
    payload_crc: u32,
    crc_ok: Option<bool>,
    len: u64,
}

impl SegmentCache {
    /// Create or re-open a cache rooted at `config.root`.
    ///
    /// The root and its shards are private (0700). Re-opening keeps every
    /// entry the index still lists, in its old LRU order.
    pub fn open(config: CacheConfig) -> Result<Self, CacheError> {
        let root = config.root;
        create_private_dir(&root)?;
        let tmp = root.join(TMP_DIR);
        create_private_dir(&tmp)?;
        clear_tmp(&tmp);

        let db_path = root.join(INDEX_FILE);
        let conn = Connection::open(&db_path)?;
        conn.execute_batch(
            "PRAGMA journal_mode = WAL;
             PRAGMA synchronous = NORMAL;
             CREATE TABLE IF NOT EXISTS segments (
                 key TEXT PRIMARY KEY NOT NULL,
                 message_id TEXT NOT NULL,
                 begin INTEGER NOT NULL,
                 end INTEGER NOT NULL,
                 payload_crc INTEGER NOT NULL,
                 crc_ok INTEGER,
                 len INTEGER NOT NULL,
                 accessed INTEGER NOT NULL
             );
             CREATE INDEX IF NOT EXISTS segments_accessed
                 ON segments (accessed);",
        )?;
        set_private_file(&db_path)?;

        let used: i64 =
            conn.query_row("SELECT COALESCE(SUM(len), 0) FROM segments", [], |row| {
                row.get(0)
            })?;
        let access_seq: i64 = conn.query_row(
            "SELECT COALESCE(MAX(accessed), 0) FROM segments",
            [],
            |row| row.get(0),
        )?;

        let shared = Arc::new(Shared {
            root,
            tmp,
            budget: config.budget_bytes,
            inner: Mutex::new(Inner {
                conn,
                used: used.max(0) as u64,
                access_seq: access_seq.max(0) as u64,
            }),
            temp_seq: AtomicU64::new(0),
            hits: AtomicU64::new(0),
            misses: AtomicU64::new(0),
            evictions: AtomicU64::new(0),
            evicted_bytes: AtomicU64::new(0),
            read_errors: AtomicU64::new(0),
            write_errors: AtomicU64::new(0),
            evict_errors: AtomicU64::new(0),
            signal: Mutex::new(Signal::default()),
            wake: Condvar::new(),
        });
        let evictor_shared = Arc::clone(&shared);
        let evictor = std::thread::Builder::new()
            .name("nzbvfs-cache-evictor".into())
            .spawn(move || evictor_main(evictor_shared))?;
        Ok(SegmentCache {
            shared,
            evictor: Some(evictor),
        })
    }

    pub fn root(&self) -> &Path {
        &self.shared.root
    }

    pub fn budget_bytes(&self) -> u64 {
        self.shared.budget
    }

    /// Where the decoded segment for `id` lives once it is stored.
    pub fn path_for(&self, id: &MessageId) -> PathBuf {
        self.path_for_key(&SegmentKey::for_id(id))
    }

    /// Read one segment. A miss, an unreadable file or a corrupt header is
    /// `None`; the caller fetches the article again. This never evicts and
    /// never panics.
    pub fn get(&self, id: &MessageId) -> Option<Decoded> {
        match self.read(id) {
            Ok(Some(decoded)) => {
                self.shared.hits.fetch_add(1, Ordering::Relaxed);
                Some(decoded)
            }
            Ok(None) => {
                self.shared.misses.fetch_add(1, Ordering::Relaxed);
                None
            }
            Err(_) => {
                self.shared.read_errors.fetch_add(1, Ordering::Relaxed);
                None
            }
        }
    }

    /// Write one decoded segment through the cache. A write that leaves the
    /// index over budget wakes the background evictor; it never evicts on the
    /// caller's thread.
    pub fn put(&self, id: &MessageId, decoded: &Decoded) -> Result<(), CacheError> {
        let result = self.store(id, decoded);
        if result.is_err() {
            self.shared.write_errors.fetch_add(1, Ordering::Relaxed);
        }
        result
    }

    pub fn stats(&self) -> CacheStats {
        let used_bytes = self.lock().used;
        CacheStats {
            hits: self.shared.hits.load(Ordering::Relaxed),
            misses: self.shared.misses.load(Ordering::Relaxed),
            evictions: self.shared.evictions.load(Ordering::Relaxed),
            evicted_bytes: self.shared.evicted_bytes.load(Ordering::Relaxed),
            read_errors: self.shared.read_errors.load(Ordering::Relaxed),
            write_errors: self.shared.write_errors.load(Ordering::Relaxed),
            evict_errors: self.shared.evict_errors.load(Ordering::Relaxed),
            used_bytes,
        }
    }

    /// Hold the evictor at its wait point. Tests use this to assert that a
    /// read or a write never evicts on the caller's thread.
    ///
    /// It holds the *next* pass: call it while the evictor is idle (no write
    /// has left the store over budget yet). A pass already in progress runs
    /// to completion. Once held, no new pass starts until
    /// [`release_eviction`] is called.
    ///
    /// [`release_eviction`]: SegmentCache::release_eviction
    #[doc(hidden)]
    pub fn hold_eviction(&self) {
        let mut signal = self
            .shared
            .signal
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        signal.held = true;
    }

    /// Let a held evictor run again, and trim now if it is behind.
    #[doc(hidden)]
    pub fn release_eviction(&self) {
        let mut signal = self
            .shared
            .signal
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        signal.held = false;
        drop(signal);
        self.shared.wake.notify_all();
    }

    pub fn used_bytes(&self) -> u64 {
        self.lock().used
    }

    fn read(&self, id: &MessageId) -> Result<Option<Decoded>, CacheError> {
        let key = SegmentKey::for_id(id);
        let row: Option<Row> = {
            let mut inner = self.lock();
            let accessed = inner.next_access();
            let row = inner
                .conn
                .query_row(
                    "SELECT message_id, begin, end, payload_crc, crc_ok, len
                     FROM segments WHERE key = ?1",
                    params![key.hex()],
                    |row| {
                        Ok(Row {
                            message_id: row.get(0)?,
                            begin: row.get::<_, i64>(1)?.max(0) as u64,
                            end: row.get::<_, i64>(2)?.max(0) as u64,
                            payload_crc: row.get::<_, i64>(3)? as u32,
                            crc_ok: row.get::<_, Option<i64>>(4)?.map(|value| value != 0),
                            len: row.get::<_, i64>(5)?.max(0) as u64,
                        })
                    },
                )
                .optional()?;
            if row.is_some() {
                // A recency touch is a write, but it is not eviction; if the
                // index is read-only the segment still reads fine.
                let _ = inner.conn.execute(
                    "UPDATE segments SET accessed = ?1 WHERE key = ?2",
                    params![accessed, key.hex()],
                );
            }
            row
        };

        let Some(row) = row else {
            return Ok(None);
        };
        if row.message_id != id.as_str() {
            self.forget(&key, &row);
            return Err(CacheError::Corrupt(
                "message-id does not match its key".into(),
            ));
        }

        let path = self.path_for_key(&key);
        let bytes = match fs::read(&path) {
            Ok(bytes) => bytes,
            Err(error) if error.kind() == io::ErrorKind::NotFound => {
                self.drop_row(&key, &row);
                return Ok(None);
            }
            Err(error) => return Err(CacheError::Io(error)),
        };

        let Some((header, payload)) = decode_segment(bytes) else {
            self.forget(&key, &row);
            return Err(CacheError::Corrupt("segment header is unusable".into()));
        };
        if header.message_id != row.message_id
            || header.begin != row.begin
            || header.end != row.end
            || header.len as usize != payload.len()
            || header.payload_crc != row.payload_crc
            || header.crc_ok != row.crc_ok
            || crc32fast::hash(&payload) != header.payload_crc
        {
            self.forget(&key, &row);
            return Err(CacheError::Corrupt(
                "segment payload does not match its header".into(),
            ));
        }

        Ok(Some(Decoded {
            begin: header.begin,
            end: header.end,
            data: Bytes::from(payload),
            crc_ok: header.crc_ok,
            meta: YencMeta::default(),
        }))
    }

    fn store(&self, id: &MessageId, decoded: &Decoded) -> Result<(), CacheError> {
        let key = SegmentKey::for_id(id);
        let payload_crc = crc32fast::hash(&decoded.data);
        let encoded = encode_segment(id, decoded, payload_crc);
        self.write_segment_file(&key, &encoded)?;

        let len = decoded.data.len() as u64;
        let mut inner = self.lock();
        let old: Option<i64> = inner
            .conn
            .query_row(
                "SELECT len FROM segments WHERE key = ?1",
                params![key.hex()],
                |row| row.get(0),
            )
            .optional()?;
        let accessed = inner.next_access();
        let insert = inner.conn.execute(
            "INSERT INTO segments
                 (key, message_id, begin, end, payload_crc, crc_ok, len, accessed)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)
             ON CONFLICT(key) DO UPDATE SET
                 message_id = excluded.message_id,
                 begin = excluded.begin,
                 end = excluded.end,
                 payload_crc = excluded.payload_crc,
                 crc_ok = excluded.crc_ok,
                 len = excluded.len,
                 accessed = excluded.accessed",
            params![
                key.hex(),
                id.as_str(),
                decoded.begin as i64,
                decoded.end as i64,
                i64::from(payload_crc),
                decoded.crc_ok.map(|ok| if ok { 1i64 } else { 0 }),
                len as i64,
                accessed,
            ],
        );
        if let Err(error) = insert {
            drop(inner);
            let _ = fs::remove_file(self.path_for_key(&key));
            return Err(CacheError::Index(error));
        }
        inner.used = inner
            .used
            .saturating_sub(old.unwrap_or(0).max(0) as u64)
            .saturating_add(len);
        let over_budget = inner.used > self.shared.budget;
        drop(inner);
        if over_budget {
            self.shared.request_eviction();
        }
        Ok(())
    }

    fn write_segment_file(&self, key: &SegmentKey, encoded: &[u8]) -> Result<(), CacheError> {
        let dir = self.shared.root.join(key.shard());
        create_private_dir(&dir)?;
        let final_path = dir.join(key.hex());
        let seq = self.shared.temp_seq.fetch_add(1, Ordering::Relaxed);
        let tmp_path =
            self.shared
                .tmp
                .join(format!("{}.{}.{seq}.tmp", key.hex(), std::process::id()));

        let mut file = open_private_file(&tmp_path)?;
        // No fsync: the decoded cache is regenerable. A segment torn by a
        // crash fails the header/CRC check on read, is forgotten, and is
        // fetched again (#32: one fsync per ~740 KB article).
        if let Err(error) = file.write_all(encoded) {
            drop(file);
            let _ = fs::remove_file(&tmp_path);
            return Err(CacheError::Io(error));
        }
        drop(file);
        if let Err(error) = fs::rename(&tmp_path, &final_path) {
            let _ = fs::remove_file(&tmp_path);
            return Err(CacheError::Io(error));
        }
        Ok(())
    }

    fn forget(&self, key: &SegmentKey, row: &Row) {
        self.drop_row(key, row);
        let _ = fs::remove_file(self.path_for_key(key));
    }

    fn drop_row(&self, key: &SegmentKey, row: &Row) {
        let mut inner = self.lock();
        if let Ok(removed) = inner
            .conn
            .execute("DELETE FROM segments WHERE key = ?1", params![key.hex()])
            && removed > 0
        {
            inner.used = inner.used.saturating_sub(row.len);
        }
    }

    fn path_for_key(&self, key: &SegmentKey) -> PathBuf {
        self.shared.root.join(key.shard()).join(key.hex())
    }

    fn lock(&self) -> MutexGuard<'_, Inner> {
        self.shared.lock()
    }
}

impl Shared {
    fn lock(&self) -> MutexGuard<'_, Inner> {
        // A panic while the index was locked does not make the rows unsafe to
        // use; recover the guard rather than propagating a panic into reads.
        self.inner
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    /// Wake the evictor. A write calls this after it has released the index
    /// lock, so the eviction it asks for can never run on the write path.
    fn request_eviction(&self) {
        let mut signal = self
            .signal
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        signal.pending = true;
        self.wake.notify_one();
    }

    fn shutting_down(&self) -> bool {
        self.signal
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .shutdown
    }

    /// Evict least-recently-used rows until the byte budget holds. Runs only
    /// on the evictor thread, taking the index lock one victim at a time so a
    /// read is never held behind a whole batch.
    fn evict_to_budget(&self) {
        while !self.shutting_down() {
            let victim = {
                let mut inner = self.lock();
                if inner.used <= self.budget {
                    return;
                }
                let victim: Option<(String, i64)> = match inner
                    .conn
                    .query_row(
                        "SELECT key, len FROM segments
                         ORDER BY accessed ASC, key ASC LIMIT 1",
                        [],
                        |row| Ok((row.get(0)?, row.get(1)?)),
                    )
                    .optional()
                {
                    Ok(victim) => victim,
                    Err(_) => {
                        self.evict_errors.fetch_add(1, Ordering::Relaxed);
                        return;
                    }
                };
                let Some((key, len)) = victim else {
                    inner.used = 0;
                    return;
                };
                if inner
                    .conn
                    .execute("DELETE FROM segments WHERE key = ?1", params![key])
                    .is_err()
                {
                    self.evict_errors.fetch_add(1, Ordering::Relaxed);
                    return;
                }
                inner.used = inner.used.saturating_sub(len.max(0) as u64);
                Some((key, len.max(0) as u64))
            };
            let Some((key, len)) = victim else {
                return;
            };
            if key.len() >= 2 {
                let path = self.root.join(&key[..2]).join(&key);
                match fs::remove_file(path) {
                    Ok(()) => {}
                    Err(error) if error.kind() == io::ErrorKind::NotFound => {}
                    Err(_) => {
                        self.evict_errors.fetch_add(1, Ordering::Relaxed);
                    }
                }
            }
            self.evictions.fetch_add(1, Ordering::Relaxed);
            nzbvfs_article::telemetry::global().cache_eviction();
            self.evicted_bytes.fetch_add(len, Ordering::Relaxed);
        }
    }
}

impl Drop for SegmentCache {
    fn drop(&mut self) {
        {
            let mut signal = self
                .shared
                .signal
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            signal.shutdown = true;
            self.shared.wake.notify_all();
        }
        if let Some(evictor) = self.evictor.take() {
            let _ = evictor.join();
        }
    }
}

fn evictor_main(shared: Arc<Shared>) {
    loop {
        {
            let mut signal = shared
                .signal
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            while !signal.pending && !signal.shutdown {
                signal = shared
                    .wake
                    .wait(signal)
                    .unwrap_or_else(|poisoned| poisoned.into_inner());
            }
            if signal.shutdown {
                return;
            }
            signal.pending = false;
            while signal.held && !signal.shutdown {
                signal = shared
                    .wake
                    .wait(signal)
                    .unwrap_or_else(|poisoned| poisoned.into_inner());
            }
            if signal.shutdown {
                return;
            }
        }
        shared.evict_to_budget();
    }
}

impl Inner {
    fn next_access(&mut self) -> i64 {
        self.access_seq = self.access_seq.saturating_add(1);
        self.access_seq.min(i64::MAX as u64) as i64
    }
}

struct StoredHeader {
    message_id: String,
    begin: u64,
    end: u64,
    payload_crc: u32,
    crc_ok: Option<bool>,
    len: u64,
}

fn encode_segment(id: &MessageId, decoded: &Decoded, payload_crc: u32) -> Vec<u8> {
    let id_bytes = id.as_str().as_bytes();
    let mut out = Vec::with_capacity(HEADER_LEN + id_bytes.len() + decoded.data.len());
    out.extend_from_slice(MAGIC);
    out.extend_from_slice(&(id_bytes.len() as u32).to_le_bytes());
    out.extend_from_slice(&decoded.begin.to_le_bytes());
    out.extend_from_slice(&decoded.end.to_le_bytes());
    out.extend_from_slice(&payload_crc.to_le_bytes());
    out.push(match decoded.crc_ok {
        None => 0,
        Some(true) => 1,
        Some(false) => 2,
    });
    out.extend_from_slice(&(decoded.data.len() as u64).to_le_bytes());
    out.extend_from_slice(id_bytes);
    out.extend_from_slice(&decoded.data);
    out
}

fn decode_segment(mut bytes: Vec<u8>) -> Option<(StoredHeader, Vec<u8>)> {
    if bytes.len() < HEADER_LEN || bytes.get(..4)? != MAGIC {
        return None;
    }
    let id_len = u32::from_le_bytes(bytes.get(4..8)?.try_into().ok()?) as usize;
    let begin = u64::from_le_bytes(bytes.get(8..16)?.try_into().ok()?);
    let end = u64::from_le_bytes(bytes.get(16..24)?.try_into().ok()?);
    let payload_crc = u32::from_le_bytes(bytes.get(24..28)?.try_into().ok()?);
    let crc_ok = match *bytes.get(28)? {
        0 => None,
        1 => Some(true),
        2 => Some(false),
        _ => return None,
    };
    let len = u64::from_le_bytes(bytes.get(29..37)?.try_into().ok()?);
    let payload_start = HEADER_LEN.checked_add(id_len)?;
    if bytes.len() != payload_start.checked_add(usize::try_from(len).ok()?)? {
        return None;
    }
    let message_id = std::str::from_utf8(bytes.get(HEADER_LEN..payload_start)?)
        .ok()?
        .to_string();
    let payload = bytes.split_off(payload_start);
    Some((
        StoredHeader {
            message_id,
            begin,
            end,
            payload_crc,
            crc_ok,
            len,
        },
        payload,
    ))
}

fn clear_tmp(tmp: &Path) {
    let Ok(entries) = fs::read_dir(tmp) else {
        return;
    };
    for entry in entries.flatten() {
        if entry.file_type().is_ok_and(|kind| kind.is_file()) {
            let _ = fs::remove_file(entry.path());
        }
    }
}

#[cfg(unix)]
fn create_private_dir(path: &Path) -> io::Result<()> {
    use std::os::unix::fs::{DirBuilderExt, PermissionsExt};
    fs::DirBuilder::new()
        .recursive(true)
        .mode(0o700)
        .create(path)?;
    fs::set_permissions(path, fs::Permissions::from_mode(0o700))
}

#[cfg(not(unix))]
fn create_private_dir(path: &Path) -> io::Result<()> {
    fs::create_dir_all(path)
}

#[cfg(unix)]
fn open_private_file(path: &Path) -> io::Result<File> {
    use std::os::unix::fs::OpenOptionsExt;
    OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(path)
}

#[cfg(not(unix))]
fn open_private_file(path: &Path) -> io::Result<File> {
    OpenOptions::new().write(true).create_new(true).open(path)
}

#[cfg(unix)]
fn set_private_file(path: &Path) -> io::Result<()> {
    use std::os::unix::fs::PermissionsExt;
    fs::set_permissions(path, fs::Permissions::from_mode(0o600))
}

#[cfg(not(unix))]
fn set_private_file(_path: &Path) -> io::Result<()> {
    Ok(())
}
