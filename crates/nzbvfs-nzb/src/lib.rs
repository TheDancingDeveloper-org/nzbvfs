//! NZB 1.1 reader: files, segments, groups, subject, poster and date.
//!
//! The parser is deliberately forgiving about element order and namespace
//! prefixes, and strict about the invariants the rest of nzbvfs relies on:
//! every file has at least one segment, and segment numbers are unique. A
//! message-id may be bracketed or bare, as SABnzbd accepts; it is stored
//! bracketed either way.

mod date;
mod error;
mod message_id;
mod nzb;

pub use date::parse_date;
pub use error::{MessageIdError, NzbError};
pub use message_id::MessageId;
pub use nzb::{Nzb, NzbFile, NzbSegment};
