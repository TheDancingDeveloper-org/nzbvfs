use std::fmt;
use std::str::FromStr;

use crate::error::MessageIdError;

/// A Usenet message-id, kept in its canonical `<local@host>` form.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct MessageId(String);

impl MessageId {
    /// Parse a message-id, with or without the angle brackets.
    ///
    /// The NZB format brackets every id, but indexers and posters regularly
    /// write a bare `local@host` and SABnzbd accepts it; refusing one would
    /// fail an otherwise usable NZB at intake. The stored form is always
    /// bracketed, so the rest of the stack sees one shape.
    pub fn parse(raw: &str) -> Result<Self, MessageIdError> {
        let trimmed = raw.trim();
        let inner = trimmed
            .strip_prefix('<')
            .and_then(|value| value.strip_suffix('>'))
            .unwrap_or(trimmed);
        if inner.is_empty() {
            return Err(MessageIdError {
                raw: raw.to_string(),
                reason: "empty message-id",
            });
        }
        if inner
            .chars()
            .any(|ch| ch.is_whitespace() || matches!(ch, '<' | '>'))
        {
            return Err(MessageIdError {
                raw: raw.to_string(),
                reason: "contains whitespace or angle brackets",
            });
        }
        Ok(MessageId(format!("<{inner}>")))
    }

    /// Normalise a value that may or may not already carry angle brackets.
    pub fn new(raw: impl Into<String>) -> Self {
        let raw = raw.into();
        let trimmed = raw.trim();
        if trimmed.starts_with('<') && trimmed.ends_with('>') && trimmed.len() > 2 {
            MessageId(trimmed.to_string())
        } else {
            MessageId(format!("<{trimmed}>"))
        }
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }

    /// The id without its angle brackets, as an NNTP argument wants it.
    pub fn inner(&self) -> &str {
        &self.0[1..self.0.len() - 1]
    }
}

impl fmt::Display for MessageId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl FromStr for MessageId {
    type Err = MessageIdError;

    fn from_str(raw: &str) -> Result<Self, Self::Err> {
        Self::parse(raw)
    }
}

impl AsRef<str> for MessageId {
    fn as_ref(&self) -> &str {
        self.as_str()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn bracketed_and_bare_ids_normalise_the_same() {
        let bracketed = MessageId::parse("<abc@example>").unwrap();
        let bare = MessageId::parse("abc@example").unwrap();
        assert_eq!(bracketed, bare);
        assert_eq!(bare.as_str(), "<abc@example>");
        assert_eq!(bare.inner(), "abc@example");
    }

    #[test]
    fn a_bad_id_is_still_refused() {
        for raw in ["", "<>", "a b@example", "<a<b@example>"] {
            assert!(MessageId::parse(raw).is_err(), "{raw:?} parsed");
        }
    }
}
