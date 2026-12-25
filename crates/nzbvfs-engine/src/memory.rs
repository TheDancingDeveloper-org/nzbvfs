//! What the engine holds in memory: the decoded "hot" articles, under one
//! process-wide byte limit, and the gauges for `/metrics` (WI-6419).

use std::collections::VecDeque;
use std::fmt::Write as _;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Mutex, MutexGuard};

use crate::source::Decoded;
use crate::volume::Span;

/// Decoded bytes all volumes together may keep hot.
const HOT_BYTES_LIMIT: usize = 64 * 1024 * 1024;
/// Recently located articles kept decoded per volume, so reads inside one
/// article do not go back to the source for it.
const HOT_PER_VOLUME: usize = 2;

pub(crate) static HOT: HotStore = HotStore::new(HOT_BYTES_LIMIT);
pub(crate) static OPEN_RELEASES: AtomicU64 = AtomicU64::new(0);
pub(crate) static VOLUMES: AtomicU64 = AtomicU64::new(0);

struct Entry {
    volume: u64,
    index: usize,
    span: Span,
    decoded: Decoded,
}

struct Entries {
    /// Least recently used first.
    list: VecDeque<Entry>,
    bytes: usize,
}

impl Entries {
    fn remove(&mut self, at: usize) -> Option<Entry> {
        let entry = self.list.remove(at)?;
        self.bytes -= entry.decoded.data.len();
        Some(entry)
    }

    fn push(&mut self, entry: Entry) {
        self.bytes += entry.decoded.data.len();
        self.list.push_back(entry);
    }
}

pub(crate) struct HotStore {
    limit: usize,
    entries: Mutex<Entries>,
}

impl HotStore {
    const fn new(limit: usize) -> Self {
        HotStore {
            limit,
            entries: Mutex::new(Entries {
                list: VecDeque::new(),
                bytes: 0,
            }),
        }
    }

    fn lock(&self) -> MutexGuard<'_, Entries> {
        self.entries.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// The article of `volume` covering `offset`, if it is still held.
    pub(crate) fn get(&self, volume: u64, offset: u64) -> Option<(usize, Span, Decoded)> {
        let mut entries = self.lock();
        let at = entries.list.iter().rposition(|entry| {
            entry.volume == volume && entry.span.begin <= offset && offset < entry.span.end
        })?;
        let entry = entries.remove(at)?;
        let hit = (entry.index, entry.span, entry.decoded.clone());
        entries.push(entry);
        Some(hit)
    }

    pub(crate) fn put(&self, volume: u64, index: usize, span: Span, decoded: Decoded) {
        let mut entries = self.lock();
        let mut kept = 0;
        for at in (0..entries.list.len()).rev() {
            let entry = &entries.list[at];
            if entry.volume != volume {
                continue;
            }
            if entry.index == index || kept + 1 >= HOT_PER_VOLUME {
                entries.remove(at);
            } else {
                kept += 1;
            }
        }
        entries.push(Entry {
            volume,
            index,
            span,
            decoded,
        });
        while entries.bytes > self.limit && entries.remove(0).is_some() {}
    }

    /// Release everything held for `volume`.
    pub(crate) fn forget(&self, volume: u64) {
        let mut entries = self.lock();
        for at in (0..entries.list.len()).rev() {
            if entries.list[at].volume == volume {
                entries.remove(at);
            }
        }
    }

    pub(crate) fn bytes(&self) -> usize {
        self.lock().bytes
    }
}

/// Prometheus text for the engine's memory gauges, process-wide.
pub fn memory_metrics() -> String {
    let mut out = String::new();
    for (name, help, value) in [
        (
            "nzbvfs_engine_open_releases",
            "Releases held in the engine's open-release cache.",
            OPEN_RELEASES.load(Ordering::Relaxed),
        ),
        (
            "nzbvfs_engine_volumes",
            "Volumes alive, cached or held by a reader.",
            VOLUMES.load(Ordering::Relaxed),
        ),
        (
            "nzbvfs_engine_hot_article_bytes",
            "Decoded bytes of the recently read articles kept in memory.",
            HOT.bytes() as u64,
        ),
    ] {
        let _ = writeln!(
            out,
            "# HELP {name} {help}\n# TYPE {name} gauge\n{name} {value}"
        );
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    fn article(begin: u64) -> (Span, Decoded) {
        (
            Span {
                begin,
                end: begin + 10,
            },
            Decoded {
                begin,
                end: begin + 10,
                data: vec![0u8; 10].into(),
                crc_ok: Some(true),
                meta: Default::default(),
            },
        )
    }

    fn put(store: &HotStore, volume: u64, index: usize) {
        let (span, decoded) = article(index as u64 * 10);
        store.put(volume, index, span, decoded);
    }

    #[test]
    fn the_byte_limit_holds_across_volumes() {
        let store = HotStore::new(30);
        for volume in 1..=3 {
            put(&store, volume, 0);
        }
        // A hit makes volume 1 the most recently used, so 2 goes first.
        assert!(store.get(1, 5).is_some());
        put(&store, 4, 0);
        assert_eq!(store.bytes(), 30);
        assert!(store.get(2, 5).is_none());
        assert!(store.get(1, 5).is_some());
    }

    #[test]
    fn a_volume_keeps_two_articles_and_can_be_forgotten() {
        let store = HotStore::new(1000);
        for index in 0..3 {
            put(&store, 1, index);
        }
        put(&store, 1, 2);
        put(&store, 2, 0);
        assert_eq!(store.bytes(), 30);
        assert!(store.get(1, 5).is_none(), "oldest of three dropped");
        assert!(store.get(1, 15).is_some());
        store.forget(1);
        assert_eq!(store.bytes(), 10);
        assert!(store.get(2, 5).is_some());
    }
}
