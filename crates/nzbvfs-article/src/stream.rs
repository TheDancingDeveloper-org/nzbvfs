//! Stream-first priority (WI-6419): which files the speculative fetches of
//! the served tree belong to, so a requested stream goes ahead of background
//! work.
//!
//! Over WebDAV a player's reads and a library scanner's look alike, so a file
//! is ranked from two signals:
//!
//! * **Playing.** A media server reports a session on the file (Plex
//!   `/status/sessions`). The signal is authoritative but late: it appears
//!   seconds after the first read.
//! * **Requested.** The file was first read within `new_window` (the instant
//!   signal, before any session exists), or has been read steadily for more
//!   than `sustained_bytes`, which a scan does not.
//! * **Background.** Everything else.
//!
//! Only speculation is ranked. A read someone is blocked on stays urgent.

use std::collections::HashMap;
use std::sync::{Mutex, MutexGuard};
use std::time::Duration;

use tokio::sync::Notify;
use tokio::time::Instant;

use crate::priority::FetchClass;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct StreamFirstConfig {
    /// How long after its first read a file counts as just requested.
    pub new_window: Duration,
    /// A file read this far without a pause of `idle` is a long stream.
    pub sustained_bytes: u64,
    /// A file not read for this long is forgotten: its next read is a new
    /// request.
    pub idle: Duration,
    /// How long a reported session is believed after its last report.
    pub playing_hold: Duration,
}

impl Default for StreamFirstConfig {
    fn default() -> Self {
        StreamFirstConfig {
            new_window: Duration::from_secs(60),
            sustained_bytes: 256 * 1024 * 1024,
            idle: Duration::from_secs(60),
            playing_hold: Duration::from_secs(15),
        }
    }
}

struct Seen {
    first: Instant,
    last: Instant,
    bytes: u64,
}

#[derive(Default)]
struct Board {
    files: HashMap<String, Seen>,
    /// Path to the instant its session report expires.
    playing: HashMap<String, Instant>,
}

impl Board {
    fn prune(&mut self, now: Instant, idle: Duration) {
        self.playing.retain(|_, until| *until > now);
        self.files
            .retain(|_, seen| now.saturating_duration_since(seen.last) < idle);
    }
}

/// The shared record of what is being read and played.
#[derive(Default)]
pub struct StreamBoard {
    config: StreamFirstConfig,
    board: Mutex<Board>,
    requested: Notify,
}

impl StreamBoard {
    pub fn new(config: StreamFirstConfig) -> Self {
        StreamBoard {
            config,
            board: Mutex::default(),
            requested: Notify::new(),
        }
    }

    fn lock(&self) -> MutexGuard<'_, Board> {
        self.board.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// `path` was opened (`bytes` 0) or `bytes` more of it were read.
    pub fn note_read(&self, path: &str, bytes: u64) {
        let now = Instant::now();
        let new = {
            let mut board = self.lock();
            board.prune(now, self.config.idle);
            match board.files.get_mut(path) {
                Some(seen) => {
                    seen.last = now;
                    seen.bytes = seen.bytes.saturating_add(bytes);
                    false
                }
                None => {
                    let seen = Seen {
                        first: now,
                        last: now,
                        bytes,
                    };
                    board.files.insert(path.to_string(), seen);
                    true
                }
            }
        };
        if new {
            self.requested.notify_one();
        }
    }

    /// Wait until a file not already being read is requested.
    pub async fn requested(&self) {
        self.requested.notified().await;
    }

    /// Whether any file was read recently (worth asking about sessions).
    pub fn active(&self) -> bool {
        let mut board = self.lock();
        board.prune(Instant::now(), self.config.idle);
        !board.files.is_empty()
    }

    /// The files a media server reports sessions on now. Returns whether the
    /// set of playing files changed.
    pub fn report_playing(&self, paths: &[String]) -> bool {
        let now = Instant::now();
        let mut board = self.lock();
        board.prune(now, self.config.idle);
        let mut changed = false;
        for path in paths {
            let until = now + self.config.playing_hold;
            changed |= board.playing.insert(path.clone(), until).is_none();
        }
        changed
    }

    /// The class for `path`'s speculative fetches now.
    pub fn speculation_class(&self, path: &str) -> FetchClass {
        let now = Instant::now();
        let mut board = self.lock();
        board.prune(now, self.config.idle);
        if board.playing.contains_key(path) {
            return FetchClass::Readahead;
        }
        let requested = board.files.get(path).is_some_and(|seen| {
            now.saturating_duration_since(seen.first) < self.config.new_window
                || seen.bytes >= self.config.sustained_bytes
        });
        if !requested {
            FetchClass::Background
        } else if board.playing.is_empty() {
            FetchClass::Readahead
        } else {
            // Perhaps a second viewer the server has not reported yet: a
            // minimum share, behind the streams known to be playing.
            FetchClass::Intake
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn board() -> StreamBoard {
        StreamBoard::new(StreamFirstConfig::default())
    }

    async fn after(secs: u64) {
        tokio::time::advance(Duration::from_secs(secs)).await;
    }

    /// Keep reading `path` so it is not forgotten.
    async fn keep(board: &StreamBoard, path: &str, secs: u64) {
        for _ in 0..secs / 10 {
            after(10).await;
            board.note_read(path, 1);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_new_request_ranks_above_an_older_one() {
        let board = board();
        board.note_read("/scan", 0);
        keep(&board, "/scan", 90).await;
        board.note_read("/new", 0);
        assert_eq!(board.speculation_class("/scan"), FetchClass::Background);
        assert_eq!(board.speculation_class("/new"), FetchClass::Readahead);
    }

    #[tokio::test(start_paused = true)]
    async fn a_reported_session_ranks_first_and_expires() {
        let board = board();
        board.note_read("/film", 0);
        keep(&board, "/film", 90).await;
        assert!(board.report_playing(&["/film".to_string()]));
        board.note_read("/new", 0);
        assert_eq!(board.speculation_class("/film"), FetchClass::Readahead);
        assert_eq!(board.speculation_class("/new"), FetchClass::Intake);
        after(20).await;
        assert_eq!(board.speculation_class("/film"), FetchClass::Background);
        assert_eq!(board.speculation_class("/new"), FetchClass::Readahead);
    }

    #[tokio::test(start_paused = true)]
    async fn a_long_read_without_a_session_stays_a_stream() {
        let board = board();
        board.note_read("/film", 0);
        keep(&board, "/film", 90).await;
        assert_eq!(board.speculation_class("/film"), FetchClass::Background);
        board.note_read("/film", 256 * 1024 * 1024);
        assert_eq!(board.speculation_class("/film"), FetchClass::Readahead);
        after(61).await;
        assert!(!board.active());
        board.note_read("/film", 0);
        assert_eq!(board.speculation_class("/film"), FetchClass::Readahead);
    }
}
