use std::fmt;

use crate::source::ArticleError;

/// Why a release could not be opened.
///
/// `Unsupported` is a final answer for this MVP (compressed, encrypted or a
/// container it does not serve), not a transient failure: Sonarr must fail the
/// release and grab another. `SizeMismatch` is the invariant from the design:
/// the member size, the chunk lengths and the volumes' yEnc extents must all
/// agree before a title is published.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum OpenError {
    /// The release's bytes are understood but not serveable.
    Unsupported { reason: String },
    /// The archive headers are malformed, truncated or not an archive.
    InvalidLayout { detail: String },
    /// The sizes disagree. Nothing may be published from this release.
    SizeMismatch {
        expected: u64,
        got: u64,
        detail: String,
    },
    /// An article could not be fetched or decoded while opening.
    Article(ArticleError),
    /// The NZB itself is unusable.
    Nzb { detail: String },
}

impl fmt::Display for OpenError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            OpenError::Unsupported { reason } => write!(f, "release is unsupported: {reason}"),
            OpenError::InvalidLayout { detail } => write!(f, "release layout is invalid: {detail}"),
            OpenError::SizeMismatch {
                expected,
                got,
                detail,
            } => write!(
                f,
                "release size invariant failed: expected {expected} bytes, got {got}: {detail}"
            ),
            OpenError::Article(error) => write!(f, "{error}"),
            OpenError::Nzb { detail } => write!(f, "NZB is unusable: {detail}"),
        }
    }
}

impl std::error::Error for OpenError {}

impl From<ArticleError> for OpenError {
    fn from(error: ArticleError) -> Self {
        OpenError::Article(error)
    }
}

/// Why a read from an already-open member failed.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ReadError {
    /// The stored layout is wrong or the volume does not cover what it claims.
    InvalidLayout { detail: String },
    /// The read asked for bytes past the member or volume end.
    OutOfRange { offset: u64, len: u64, size: u64 },
    /// An article could not be fetched.
    Article(ArticleError),
    /// The article is missing or corrupt and a PAR2 repair is still running.
    /// The repair continues in the background and writes through the sink, so
    /// the next read is served from the cache rather than repaired again.
    RepairPending { id: String },
    /// Repair ran and could not produce the article.
    Repair { detail: String },
    /// Repair could not run because no PAR2 file in the set describes the
    /// volume. A typed variant so callers need not match on message text
    /// (WI-4534).
    RepairNotCovered,
}

impl fmt::Display for ReadError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            ReadError::InvalidLayout { detail } => write!(f, "layout error: {detail}"),
            ReadError::OutOfRange { offset, len, size } => write!(
                f,
                "read of {len} bytes at {offset} runs past the {size}-byte member"
            ),
            ReadError::Article(error) => write!(f, "{error}"),
            ReadError::RepairPending { id } => {
                write!(f, "article {id} is being repaired; retry the read")
            }
            ReadError::Repair { detail } => write!(f, "repair failed: {detail}"),
            ReadError::RepairNotCovered => write!(
                f,
                "repair failed: {}",
                crate::recovery::RepairFailure::NotCovered
            ),
        }
    }
}

impl std::error::Error for ReadError {}

impl From<ArticleError> for ReadError {
    fn from(error: ArticleError) -> Self {
        ReadError::Article(error)
    }
}

impl From<ReadError> for OpenError {
    fn from(error: ReadError) -> Self {
        match error {
            ReadError::Article(article) => OpenError::Article(article),
            other => OpenError::InvalidLayout {
                detail: other.to_string(),
            },
        }
    }
}

impl From<OpenError> for ReadError {
    fn from(error: OpenError) -> Self {
        match error {
            OpenError::Article(article) => ReadError::Article(article),
            other => ReadError::InvalidLayout {
                detail: other.to_string(),
            },
        }
    }
}

pub(crate) fn invalid(detail: impl Into<String>) -> OpenError {
    OpenError::InvalidLayout {
        detail: detail.into(),
    }
}

pub(crate) fn unsupported(reason: impl Into<String>) -> OpenError {
    OpenError::Unsupported {
        reason: reason.into(),
    }
}

pub(crate) fn mismatch(expected: u64, got: u64, detail: impl Into<String>) -> OpenError {
    OpenError::SizeMismatch {
        expected,
        got,
        detail: detail.into(),
    }
}
