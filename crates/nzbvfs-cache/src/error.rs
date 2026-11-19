use std::fmt;
use std::io;

/// A cache failure. Cache failures are never fatal to a read: the fetcher
/// serves from memory and counts the error.
#[derive(Debug)]
pub enum CacheError {
    /// Creating the cache directory, a shard, a segment file or the index
    /// failed. A full disk lands here.
    Io(io::Error),
    /// The LRU index could not be read or written.
    Index(rusqlite::Error),
    /// A segment file did not have the layout or checksum its index row
    /// claims. It is dropped and fetched again.
    Corrupt(String),
}

impl fmt::Display for CacheError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            CacheError::Io(error) => write!(f, "cache I/O error: {error}"),
            CacheError::Index(error) => write!(f, "cache index error: {error}"),
            CacheError::Corrupt(detail) => write!(f, "cache segment is corrupt: {detail}"),
        }
    }
}

impl std::error::Error for CacheError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            CacheError::Io(error) => Some(error),
            CacheError::Index(error) => Some(error),
            CacheError::Corrupt(_) => None,
        }
    }
}

impl From<io::Error> for CacheError {
    fn from(error: io::Error) -> Self {
        CacheError::Io(error)
    }
}

impl From<rusqlite::Error> for CacheError {
    fn from(error: rusqlite::Error) -> Self {
        CacheError::Index(error)
    }
}
