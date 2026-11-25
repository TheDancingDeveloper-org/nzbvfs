//! Catalogue errors: no operation panics on an absent or malformed path.

use std::fmt;

use nzbvfs_engine::OpenError;

pub type Result<T> = std::result::Result<T, CatalogError>;

/// Why a catalogue operation failed.
#[derive(Debug)]
pub enum CatalogError {
    /// The sqlite database could not be opened, read or written.
    Sqlite(rusqlite::Error),
    /// The in-process connection lock was poisoned.
    Poisoned,
    /// A path is empty, contains NUL, or uses `..`.
    InvalidPath(String),
    /// The path is not in the catalogue.
    NotFound(String),
    /// A member or directory already owns the path.
    AlreadyExists(String),
    /// A parent path is a member, not a directory.
    NotADirectory(String),
    /// The path is a directory; `unlink` removes rows, `rmdir` removes dirs.
    IsADirectory(String),
    /// A directory cannot be removed while it has members or child directories.
    NotEmpty(String),
    /// Only `pending -> ready|failed` is allowed.
    InvalidTransition { path: String, state: &'static str },
    /// The layout is invalid or cannot be serialised.
    Layout(OpenError),
    /// A stored row does not satisfy the catalogue's invariants.
    Corrupt(String),
    /// The database was written by a newer schema than this binary knows.
    SchemaTooNew { found: u32, supported: u32 },
    /// Candidate sets are off: the `candidates.enabled` flag is off and no
    /// candidate table exists.
    CandidatesDisabled,
    /// A slot or candidate id names nothing, or the candidate is not
    /// eligible for the operation.
    Candidate(String),
}

impl fmt::Display for CatalogError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            CatalogError::Sqlite(error) => write!(f, "catalogue database error: {error}"),
            CatalogError::Poisoned => f.write_str("catalogue connection lock is poisoned"),
            CatalogError::InvalidPath(path) => write!(f, "invalid catalogue path: {path:?}"),
            CatalogError::NotFound(path) => write!(f, "no catalogue entry at {path:?}"),
            CatalogError::AlreadyExists(path) => {
                write!(f, "catalogue path already exists: {path:?}")
            }
            CatalogError::NotADirectory(path) => write!(f, "not a directory: {path:?}"),
            CatalogError::IsADirectory(path) => write!(f, "path is a directory: {path:?}"),
            CatalogError::NotEmpty(path) => write!(f, "directory is not empty: {path:?}"),
            CatalogError::InvalidTransition { path, state } => {
                write!(f, "cannot transition {path:?} out of {state}")
            }
            CatalogError::Layout(error) => write!(f, "stored layout is invalid: {error}"),
            CatalogError::Corrupt(detail) => write!(f, "catalogue row is corrupt: {detail}"),
            CatalogError::SchemaTooNew { found, supported } => write!(
                f,
                "catalogue schema version {found} is newer than supported {supported}"
            ),
            CatalogError::CandidatesDisabled => f.write_str("candidate sets are disabled"),
            CatalogError::Candidate(detail) => write!(f, "candidate: {detail}"),
        }
    }
}

impl std::error::Error for CatalogError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            CatalogError::Sqlite(error) => Some(error),
            CatalogError::Layout(error) => Some(error),
            _ => None,
        }
    }
}

impl From<rusqlite::Error> for CatalogError {
    fn from(error: rusqlite::Error) -> Self {
        CatalogError::Sqlite(error)
    }
}

impl From<OpenError> for CatalogError {
    fn from(error: OpenError) -> Self {
        CatalogError::Layout(error)
    }
}

pub(crate) fn is_unique_violation(error: &rusqlite::Error) -> bool {
    matches!(
        error,
        rusqlite::Error::SqliteFailure(code, _)
            if code.code == rusqlite::ErrorCode::ConstraintViolation && code.extended_code == 2067
    )
}
