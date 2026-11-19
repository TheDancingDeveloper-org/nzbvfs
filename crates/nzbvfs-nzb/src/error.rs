use std::fmt;

/// Why a message-id could not be parsed.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MessageIdError {
    pub raw: String,
    pub reason: &'static str,
}

impl fmt::Display for MessageIdError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "invalid message-id {:?}: {}", self.raw, self.reason)
    }
}

impl std::error::Error for MessageIdError {}

/// Why an NZB document could not be read.
#[derive(Debug)]
pub enum NzbError {
    Xml(quick_xml::Error),
    Io(std::io::Error),
    MessageId(MessageIdError),
    Invalid(String),
}

impl fmt::Display for NzbError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            NzbError::Xml(error) => write!(f, "NZB XML error: {error}"),
            NzbError::Io(error) => write!(f, "NZB read error: {error}"),
            NzbError::MessageId(error) => error.fmt(f),
            NzbError::Invalid(detail) => write!(f, "invalid NZB: {detail}"),
        }
    }
}

impl std::error::Error for NzbError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            NzbError::Xml(error) => Some(error),
            NzbError::Io(error) => Some(error),
            NzbError::MessageId(error) => Some(error),
            NzbError::Invalid(_) => None,
        }
    }
}

impl From<quick_xml::Error> for NzbError {
    fn from(error: quick_xml::Error) -> Self {
        NzbError::Xml(error)
    }
}

impl From<std::io::Error> for NzbError {
    fn from(error: std::io::Error) -> Self {
        NzbError::Io(error)
    }
}

impl From<MessageIdError> for NzbError {
    fn from(error: MessageIdError) -> Self {
        NzbError::MessageId(error)
    }
}
