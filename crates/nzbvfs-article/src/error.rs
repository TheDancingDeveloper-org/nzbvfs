use std::fmt;

/// A typed article failure. Nothing from Atlas leaks as `anyhow`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ArticleError {
    /// Every server either said it has not got the article or was skipped
    /// from the miss cache. `tried` is in priority order and also names the
    /// servers skipped from the cache.
    Missing { tried: Vec<String> },
    /// The article was fetched but its yEnc CRC did not match.
    Corrupt { crc_expected: u32, crc_got: u32 },
    /// A server could not be reached, timed out, or failed temporarily.
    Timeout,
    /// A server rejected the credentials.
    Auth,
    /// The article or the reply was malformed.
    Protocol { detail: String },
}

impl fmt::Display for ArticleError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            ArticleError::Missing { tried } if tried.is_empty() => {
                f.write_str("article missing: no servers were configured")
            }
            ArticleError::Missing { tried } => {
                write!(
                    f,
                    "article missing on every server tried: {}",
                    tried.join(", ")
                )
            }
            ArticleError::Corrupt {
                crc_expected,
                crc_got,
            } => write!(
                f,
                "article is corrupt: yEnc CRC {crc_expected:08x}, got {crc_got:08x}"
            ),
            ArticleError::Timeout => {
                f.write_str("article fetch timed out or the server was unavailable")
            }
            ArticleError::Auth => f.write_str("article server rejected the credentials"),
            ArticleError::Protocol { detail } => write!(f, "article protocol error: {detail}"),
        }
    }
}

impl std::error::Error for ArticleError {}
