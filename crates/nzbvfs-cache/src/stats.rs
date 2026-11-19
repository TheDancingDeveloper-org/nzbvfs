/// A snapshot of the cache counters and the bytes it currently holds.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct CacheStats {
    pub hits: u64,
    pub misses: u64,
    /// Segments removed to stay inside the budget, and the bytes freed.
    pub evictions: u64,
    pub evicted_bytes: u64,
    /// A read failed (unreadable or corrupt segment) and fell back to a miss.
    pub read_errors: u64,
    /// A write failed (a full disk, for one); the caller still got its bytes.
    pub write_errors: u64,
    /// A victim's row was dropped but its file could not be removed.
    pub evict_errors: u64,
    pub used_bytes: u64,
}
