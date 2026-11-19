use std::fmt;
use std::str::FromStr;

use crate::error::MessageIdError;

/// A Usenet message-id, kept in its canonical `<local@host>` form.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct MessageId(String);

impl MessageId {
    /// Parse a message-id, requiring the angle brackets the NZB format uses.
    pub fn parse(raw: &str) -> Result<Self, MessageIdError> {
        let trimmed = raw.trim();
        let Some(inner) = trimmed
            .strip_prefix('<')
            .and_then(|value| value.strip_suffix('>'))
        else {
            return Err(MessageIdError {
                raw: raw.to_string(),
                reason: "missing angle brackets",
            });
        };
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
