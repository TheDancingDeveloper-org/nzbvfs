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

impl ArticleError {
    /// Whether asking again later may succeed: a timeout, a dropped
    /// connection, or a server or proxy that answered busy. Never a verdict
    /// on the article.
    pub fn is_transient(&self) -> bool {
        matches!(self, ArticleError::Timeout)
    }
}

/// The 4xx/502/503 code of an "Unexpected ... response NNN: ..." protocol
/// message, when it is one a busy server sends: 400 (too many connections),
/// 502 and 503. A 430 (no such article) is never one of them.
pub(crate) fn busy_reply_code(message: &str) -> Option<u16> {
    let rest = message.split("response ").nth(1)?;
    let code: u16 = rest.get(..3)?.parse().ok()?;
    matches!(code, 400 | 502 | 503).then_some(code)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn busy_codes_are_found_in_the_message() {
        assert_eq!(
            busy_reply_code("Unexpected ARTICLE response 503: busy"),
            Some(503)
        );
        assert_eq!(
            busy_reply_code("Unexpected ARTICLE response 400: too many"),
            Some(400)
        );
        assert_eq!(
            busy_reply_code("Unexpected ARTICLE response 430: gone"),
            None
        );
        assert_eq!(busy_reply_code("pipeline bookkeeping lost its place"), None);
    }

    #[test]
    fn only_timeout_is_transient() {
        assert!(ArticleError::Timeout.is_transient());
        assert!(!ArticleError::Auth.is_transient());
        assert!(!ArticleError::Protocol { detail: "x".into() }.is_transient());
        assert!(!ArticleError::Missing { tried: vec![] }.is_transient());
    }
}
