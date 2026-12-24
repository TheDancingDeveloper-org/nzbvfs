//! Stream-first priority (WI-6419): which files the speculative fetches of
//! the served tree belong to, so a requested stream goes ahead of background
//! work.
//!
//! Over WebDAV a player's reads and a library scanner's look alike, so a file
//! is ranked from what is known:
//!
//! * **Playing.** A media server reports a session on the file (Plex
//!   `/status/sessions`). Authoritative but late: it appears seconds after
//!   the first read.
//! * **Viewer.** The file was opened by a client that is not one of the
//!   `scanners` (the hosts that also run library analysis), for example
//!   Ether. It needs no session.
//! * **Requested.** A scanner's file first read within `new_window` (the
//!   instant signal, before any session exists), or read steadily for more
//!   than `sustained_bytes`, which a scan does not.
//! * **Background.** The rest of the scanners' files.
//!
//! A file is only ever put in the background on positive evidence. With no
//! `scanners` configured nobody can be told from a viewer, so no file being
//! read is; nor is any while sessions cannot be read.
//!
//! Only speculation is ranked. A read someone is blocked on stays urgent.

use std::collections::HashMap;
use std::future::Future;
use std::net::IpAddr;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Mutex, MutexGuard};
use std::time::Duration;

use tokio::sync::Notify;
use tokio::time::Instant;

use crate::priority::FetchClass;

tokio::task_local! {
    static PEER: IpAddr;
}

/// Run `future`, a client connection, with `peer` as the reader's address.
pub async fn from_peer<F: Future>(peer: IpAddr, future: F) -> F::Output {
    PEER.scope(peer.to_canonical(), future).await
}

#[derive(Clone, Debug, PartialEq, Eq)]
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
    /// The addresses whose reads may be library analysis (the media server).
    /// Any other client is a viewer.
    pub scanners: Vec<IpAddr>,
}

impl Default for StreamFirstConfig {
    fn default() -> Self {
        StreamFirstConfig {
            new_window: Duration::from_secs(60),
            sustained_bytes: 256 * 1024 * 1024,
            idle: Duration::from_secs(60),
            playing_hold: Duration::from_secs(15),
            scanners: Vec::new(),
        }
    }
}

struct Seen {
    first: Instant,
    last: Instant,
    bytes: u64,
    viewer: bool,
}

#[derive(Default)]
struct Board {
    files: HashMap<String, Seen>,
    /// Path to the instant its session report expires.
    playing: HashMap<String, Instant>,
    /// The media server's sessions cannot be read.
    blind: bool,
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
    asked: AtomicU64,
}

impl StreamBoard {
    pub fn new(config: StreamFirstConfig) -> Self {
        StreamBoard {
            config,
            board: Mutex::default(),
            requested: Notify::new(),
            asked: AtomicU64::new(0),
        }
    }

    fn lock(&self) -> MutexGuard<'_, Board> {
        self.board.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// `path` was opened (`bytes` 0) or `bytes` more of it were read.
    pub fn note_read(&self, path: &str, bytes: u64) {
        let now = Instant::now();
        let viewer = !self.config.scanners.is_empty()
            && PEER
                .try_with(|peer| !self.config.scanners.contains(peer))
                .unwrap_or(false);
        let new = {
            let mut board = self.lock();
            board.prune(now, self.config.idle);
            match board.files.get_mut(path) {
                Some(seen) => {
                    seen.last = now;
                    seen.bytes = seen.bytes.saturating_add(bytes);
                    seen.viewer |= viewer;
                    false
                }
                None => {
                    let seen = Seen {
                        first: now,
                        last: now,
                        bytes,
                        viewer,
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

    /// Whether the media server's sessions can be read. While they cannot,
    /// no file being read is put in the background.
    pub fn report_blind(&self, blind: bool) {
        self.lock().blind = blind;
    }

    /// How many times a fetch has asked for a class.
    pub fn classifications(&self) -> u64 {
        self.asked.load(Ordering::Relaxed)
    }

    /// The class for `path`'s speculative fetches now.
    pub fn speculation_class(&self, path: &str) -> FetchClass {
        self.asked.fetch_add(1, Ordering::Relaxed);
        let now = Instant::now();
        let mut board = self.lock();
        board.prune(now, self.config.idle);
        if board.playing.contains_key(path) {
            return FetchClass::Readahead;
        }
        let Some(seen) = board.files.get(path) else {
            return FetchClass::Background;
        };
        if seen.viewer || board.blind {
            return FetchClass::Readahead;
        }
        let requested = self.config.scanners.is_empty()
            || now.saturating_duration_since(seen.first) < self.config.new_window
            || seen.bytes >= self.config.sustained_bytes;
        if !requested {
            FetchClass::Background
        } else if board.playing.is_empty() && !board.files.values().any(|seen| seen.viewer) {
            FetchClass::Readahead
        } else {
            // Perhaps a second viewer the server has not reported yet: a
            // minimum share, behind the streams known to be watched.
            FetchClass::Intake
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const SCANNER: IpAddr = IpAddr::V4(std::net::Ipv4Addr::new(10, 0, 0, 1));
    const ETHER: IpAddr = IpAddr::V4(std::net::Ipv4Addr::new(10, 0, 0, 2));

    fn board() -> StreamBoard {
        StreamBoard::new(StreamFirstConfig {
            scanners: vec![SCANNER],
            ..StreamFirstConfig::default()
        })
    }

    #[tokio::test(start_paused = true)]
    async fn a_viewer_without_a_session_outranks_scans() {
        let board = board();
        from_peer(ETHER, async { board.note_read("/film", 0) }).await;
        for _ in 0..9 {
            after(10).await;
            from_peer(ETHER, async { board.note_read("/film", 1) }).await;
        }
        from_peer(SCANNER, async { board.note_read("/scan", 0) }).await;
        assert_eq!(board.speculation_class("/film"), FetchClass::Readahead);
        assert_eq!(board.speculation_class("/scan"), FetchClass::Intake);
    }

    #[tokio::test(start_paused = true)]
    async fn nothing_read_is_demoted_without_evidence() {
        let unconfigured = StreamBoard::default();
        unconfigured.note_read("/film", 0);
        keep(&unconfigured, "/film", 90).await;
        unconfigured.note_read("/new", 0);
        assert_eq!(
            unconfigured.speculation_class("/film"),
            FetchClass::Readahead
        );

        let blind = board();
        blind.note_read("/film", 0);
        keep(&blind, "/film", 90).await;
        blind.report_blind(true);
        assert_eq!(blind.speculation_class("/film"), FetchClass::Readahead);
        blind.report_blind(false);
        assert_eq!(blind.speculation_class("/film"), FetchClass::Background);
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
