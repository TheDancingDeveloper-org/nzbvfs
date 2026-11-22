//! The probe cache: the few byte ranges a media probe reads, kept at intake.
//!
//! `ffprobe`, Sonarr's import preview and Plex's analysis read a file's
//! container header, its index (Matroska SeekHead/Info/Tracks/Cues, MP4
//! `ftyp`/`moov`) and its tail, and nothing else. Without this cache every
//! one of those reads is a cold article fetch (~1-1.8 s each). At intake the
//! engine reads those ranges once ([`plan_ranges`]) and stores them here;
//! [`crate::Member::read_at`] serves any read that falls inside a stored
//! range from the store without touching the article source.
//!
//! No `ffprobe` binary is run: the ranges come from a small in-tree parser
//! for the two containers that carry an index away from the head (Matroska
//! and MP4), plus a fixed head and tail for everything else. The store is
//! metadata-sized and separately bounded: at most `member_cap` bytes per
//! member and `total_cap` bytes overall, evicting the least recently used
//! member. It is independent of the segment cache, so streaming never evicts
//! it, and it lives in its own directory so it survives a restart.

use std::collections::HashMap;
use std::fs::{self, File};
use std::io::{self, Read, Write};
use std::os::unix::fs::FileExt;
use std::path::{Path, PathBuf};
use std::sync::Mutex;

use sha2::{Digest, Sha256};

/// Per-member bound, bytes (operator default 2 MiB).
pub const DEFAULT_MEMBER_CAP: u64 = 2 * 1024 * 1024;
/// Total bound, bytes.
pub const DEFAULT_TOTAL_CAP: u64 = 4 * 1024 * 1024 * 1024;
/// Head recorded for every member.
pub const HEAD_BYTES: u64 = 512 * 1024;
/// Tail recorded for every member.
pub const TAIL_BYTES: u64 = 128 * 1024;

const MAGIC: &[u8; 8] = b"NZBVPRB1";
const SUFFIX: &str = ".probe";

/// A byte range of a member.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Range {
    pub start: u64,
    pub len: u64,
}

struct Entry {
    /// Sorted, non-overlapping, non-adjacent, with the file offset of each
    /// range's bytes.
    ranges: Vec<(Range, u64)>,
    bytes: u64,
    stamp: u64,
}

struct State {
    entries: HashMap<String, Entry>,
    total: u64,
    clock: u64,
}

pub struct ProbeStore {
    dir: PathBuf,
    member_cap: u64,
    total_cap: u64,
    state: Mutex<State>,
}

/// The key a member's ranges are stored under.
pub fn member_key(release_id: &str, index: usize, name: &str, size: u64) -> String {
    let mut hash = Sha256::new();
    hash.update(release_id.as_bytes());
    hash.update([0]);
    hash.update(index.to_le_bytes());
    hash.update(name.as_bytes());
    hash.update([0]);
    hash.update(size.to_le_bytes());
    hash.finalize().iter().map(|b| format!("{b:02x}")).collect()
}

impl ProbeStore {
    /// Open (creating) the store at `dir`, loading the index of what a
    /// previous run left there. Unreadable or foreign files are removed.
    pub fn open(dir: impl Into<PathBuf>, member_cap: u64, total_cap: u64) -> io::Result<Self> {
        let dir = dir.into();
        fs::create_dir_all(&dir)?;
        let mut loaded = Vec::new();
        for item in fs::read_dir(&dir)? {
            let item = item?;
            let path = item.path();
            let Some(key) = path
                .file_name()
                .and_then(|n| n.to_str())
                .and_then(|n| n.strip_suffix(SUFFIX))
                .map(str::to_string)
            else {
                if path.extension().is_some_and(|e| e == "tmp") {
                    let _ = fs::remove_file(&path);
                }
                continue;
            };
            match read_index(&path) {
                Ok(ranges) => {
                    let mtime = item
                        .metadata()
                        .and_then(|m| m.modified())
                        .ok()
                        .and_then(|t| t.duration_since(std::time::UNIX_EPOCH).ok())
                        .map_or(0, |d| d.as_nanos());
                    loaded.push((mtime, key, ranges));
                }
                Err(_) => {
                    let _ = fs::remove_file(&path);
                }
            }
        }
        loaded.sort_by_key(|(mtime, ..)| *mtime);
        let mut state = State {
            entries: HashMap::new(),
            total: 0,
            clock: 0,
        };
        for (_, key, ranges) in loaded {
            let bytes = ranges.iter().map(|(r, _)| r.len).sum();
            state.clock += 1;
            state.total += bytes;
            state.entries.insert(
                key,
                Entry {
                    ranges,
                    bytes,
                    stamp: state.clock,
                },
            );
        }
        let store = ProbeStore {
            dir,
            member_cap,
            total_cap,
            state: Mutex::new(state),
        };
        store.evict();
        Ok(store)
    }

    pub fn member_cap(&self) -> u64 {
        self.member_cap
    }

    pub fn total_cap(&self) -> u64 {
        self.total_cap
    }

    pub fn used_bytes(&self) -> u64 {
        self.state.lock().map_or(0, |s| s.total)
    }

    pub fn members(&self) -> usize {
        self.state.lock().map_or(0, |s| s.entries.len())
    }

    /// Whether a probe record exists for `key` (an empty record counts: the
    /// pass ran and found nothing worth keeping).
    pub fn has(&self, key: &str) -> bool {
        self.state.lock().is_ok_and(|s| s.entries.contains_key(key))
    }

    /// Serve `buf` from the stored ranges when one range covers all of
    /// `offset..offset + buf.len()`. Returns false otherwise (a partial hit
    /// is not served: the caller reads normally).
    pub fn read(&self, key: &str, offset: u64, buf: &mut [u8]) -> bool {
        if buf.is_empty() {
            return false;
        }
        let end = offset + buf.len() as u64;
        let at = {
            let Ok(mut state) = self.state.lock() else {
                return false;
            };
            state.clock += 1;
            let stamp = state.clock;
            let Some(entry) = state.entries.get_mut(key) else {
                return false;
            };
            let Some((range, file_at)) = entry
                .ranges
                .iter()
                .find(|(r, _)| r.start <= offset && end <= r.start + r.len)
            else {
                return false;
            };
            let at = file_at + (offset - range.start);
            entry.stamp = stamp;
            at
        };
        match File::open(self.path(key)).and_then(|f| f.read_exact_at(buf, at)) {
            Ok(()) => true,
            Err(_) => false,
        }
    }

    /// Store `ranges` (each with its bytes) for `key`, replacing any earlier
    /// record. Ranges are merged and trimmed so the record never exceeds the
    /// per-member bound; earlier entries win when trimming.
    pub fn put(&self, key: &str, ranges: Vec<(Range, Vec<u8>)>) -> io::Result<()> {
        let kept = bound(ranges, self.member_cap);
        let path = self.path(key);
        let tmp = path.with_extension("tmp");
        let mut file = File::create(&tmp)?;
        file.write_all(MAGIC)?;
        file.write_all(&(kept.len() as u32).to_le_bytes())?;
        for (range, _) in &kept {
            file.write_all(&range.start.to_le_bytes())?;
            file.write_all(&range.len.to_le_bytes())?;
        }
        let mut index = Vec::with_capacity(kept.len());
        let mut at = 12 + 16 * kept.len() as u64;
        for (range, bytes) in &kept {
            file.write_all(bytes)?;
            index.push((*range, at));
            at += range.len;
        }
        file.sync_all()?;
        drop(file);
        fs::rename(&tmp, &path)?;
        let bytes = kept.iter().map(|(r, _)| r.len).sum();
        {
            let mut state = self
                .state
                .lock()
                .map_err(|_| io::Error::other("probe store poisoned"))?;
            state.clock += 1;
            let stamp = state.clock;
            if let Some(old) = state.entries.insert(
                key.to_string(),
                Entry {
                    ranges: index,
                    bytes,
                    stamp,
                },
            ) {
                state.total -= old.bytes;
            }
            state.total += bytes;
        }
        self.evict();
        Ok(())
    }

    fn path(&self, key: &str) -> PathBuf {
        self.dir.join(format!("{key}{SUFFIX}"))
    }

    fn evict(&self) {
        let Ok(mut state) = self.state.lock() else {
            return;
        };
        while state.total > self.total_cap {
            let Some(oldest) = state
                .entries
                .iter()
                .min_by_key(|(_, e)| e.stamp)
                .map(|(k, _)| k.clone())
            else {
                break;
            };
            if let Some(entry) = state.entries.remove(&oldest) {
                state.total -= entry.bytes;
            }
            let _ = fs::remove_file(self.path(&oldest));
        }
    }
}

/// Merge overlapping or adjacent ranges and cut the record to `cap` bytes,
/// keeping earlier list entries first.
fn bound(ranges: Vec<(Range, Vec<u8>)>, cap: u64) -> Vec<(Range, Vec<u8>)> {
    // Admit in priority order, trimming the last one to what is left.
    let mut admitted: Vec<(Range, Vec<u8>)> = Vec::new();
    let mut used = 0u64;
    for (range, bytes) in ranges {
        let room = cap.saturating_sub(used);
        let take = range.len.min(room).min(bytes.len() as u64);
        if take == 0 {
            continue;
        }
        used += take;
        admitted.push((
            Range {
                start: range.start,
                len: take,
            },
            bytes[..take as usize].to_vec(),
        ));
    }
    admitted.sort_by_key(|(r, _)| r.start);
    let mut merged: Vec<(Range, Vec<u8>)> = Vec::new();
    for (range, bytes) in admitted {
        if let Some((last, data)) = merged.last_mut() {
            let last_end = last.start + last.len;
            if range.start <= last_end {
                let end = range.start + range.len;
                if end > last_end {
                    let skip = (last_end - range.start) as usize;
                    data.extend_from_slice(&bytes[skip..]);
                    last.len = end - last.start;
                }
                continue;
            }
        }
        merged.push((range, bytes));
    }
    merged
}

fn read_index(path: &Path) -> io::Result<Vec<(Range, u64)>> {
    let mut file = File::open(path)?;
    let mut head = [0u8; 12];
    file.read_exact(&mut head)?;
    if &head[..8] != MAGIC {
        return Err(io::Error::other("not a probe file"));
    }
    let count = u32::from_le_bytes([head[8], head[9], head[10], head[11]]) as usize;
    if count > 1024 {
        return Err(io::Error::other("implausible probe index"));
    }
    let mut table = vec![0u8; count * 16];
    file.read_exact(&mut table)?;
    let mut at = 12 + table.len() as u64;
    let mut out = Vec::with_capacity(count);
    for entry in table.as_chunks::<16>().0.iter() {
        let start = u64::from_le_bytes(entry[..8].try_into().unwrap_or_default());
        let len = u64::from_le_bytes(entry[8..].try_into().unwrap_or_default());
        out.push((Range { start, len }, at));
        at += len;
    }
    if file.metadata()?.len() < at {
        return Err(io::Error::other("truncated probe file"));
    }
    Ok(out)
}

// ---------------------------------------------------------------------------
// Range planning: which ranges would a probe read?

/// What the planner needs from a member: bytes at an offset.
pub trait Reader {
    fn read(
        &self,
        offset: u64,
        buf: &mut [u8],
    ) -> impl std::future::Future<Output = io::Result<usize>> + Send;
}

/// Plan, read and return the ranges a probe of this member would read, in
/// priority order, never more than `cap` bytes in total.
pub async fn plan_ranges<R: Reader>(
    reader: &R,
    size: u64,
    cap: u64,
) -> io::Result<Vec<(Range, Vec<u8>)>> {
    let head_len = HEAD_BYTES.min(size).min(cap);
    let mut head = vec![0u8; head_len as usize];
    let got = reader.read(0, &mut head).await?;
    head.truncate(got);
    let mut out = vec![(
        Range {
            start: 0,
            len: head.len() as u64,
        },
        head.clone(),
    )];
    let tail_len = TAIL_BYTES.min(size.saturating_sub(head.len() as u64));
    if tail_len > 0 {
        let start = size - tail_len;
        let mut tail = vec![0u8; tail_len as usize];
        let got = reader.read(start, &mut tail).await?;
        tail.truncate(got);
        out.push((
            Range {
                start,
                len: tail.len() as u64,
            },
            tail,
        ));
    }
    let wanted = if head.starts_with(&[0x1A, 0x45, 0xDF, 0xA3]) {
        matroska_index(&head, size)
    } else if head.get(4..8) == Some(b"ftyp") {
        mp4_index(reader, &head, size).await
    } else {
        Vec::new()
    };
    for want in wanted {
        let end = want.start.saturating_add(want.len).min(size);
        if want.start >= end {
            continue;
        }
        let len = (end - want.start).min(cap);
        let mut buf = vec![0u8; len as usize];
        let got = reader.read(want.start, &mut buf).await?;
        buf.truncate(got);
        out.push((
            Range {
                start: want.start,
                len: buf.len() as u64,
            },
            buf,
        ));
    }
    Ok(out)
}

/// An EBML variable-length value: `(value, length)`. `keep_marker` keeps the
/// length-marker bit (element ids); sizes drop it.
fn vint(buf: &[u8], keep_marker: bool) -> Option<(u64, usize)> {
    let first = *buf.first()?;
    let len = first.leading_zeros() as usize + 1;
    if len > 8 || buf.len() < len {
        return None;
    }
    let mut value = if keep_marker {
        u64::from(first)
    } else {
        u64::from(first & 0xFFu8.checked_shr(len as u32).unwrap_or(0))
    };
    for b in &buf[1..len] {
        value = (value << 8) | u64::from(*b);
    }
    Some((value, len))
}

const ID_SEGMENT: u64 = 0x1853_8067;
const ID_EBML: u64 = 0x1A45_DFA3;
const ID_SEEKHEAD: u64 = 0x114D_9B74;
const ID_SEEK: u64 = 0x4DBB;
const ID_SEEKID: u64 = 0x53AB;
const ID_SEEKPOS: u64 = 0x53AC;
const ID_CLUSTER: u64 = 0x1F43_B675;
const ID_INFO: u64 = 0x1549_A966;
const ID_TRACKS: u64 = 0x1654_AE6B;
const ID_CUES: u64 = 0x1C53_BB6B;
const ID_TAGS: u64 = 0x1254_C367;
const ID_CHAPTERS: u64 = 0x1043_A770;

/// Matroska: the children of the Segment that precede the first Cluster, plus
/// the elements the SeekHead points at (Cues is usually after the clusters).
fn matroska_index(head: &[u8], size: u64) -> Vec<Range> {
    let mut out = Vec::new();
    let Some((id, idl)) = vint(head, true) else {
        return out;
    };
    let Some((len, sl)) = vint(&head[idl..], false) else {
        return out;
    };
    if id != ID_EBML {
        return out;
    }
    let mut pos = idl + sl + len as usize;
    let Some((sid, sidl)) = head.get(pos..).and_then(|b| vint(b, true)) else {
        return out;
    };
    if sid != ID_SEGMENT {
        return out;
    }
    let Some((_, ssl)) = head.get(pos + sidl..).and_then(|b| vint(b, false)) else {
        return out;
    };
    pos += sidl + ssl;
    let seg_start = pos as u64;
    let interesting = |id| {
        matches!(
            id,
            ID_SEEKHEAD | ID_INFO | ID_TRACKS | ID_CUES | ID_TAGS | ID_CHAPTERS
        )
    };
    while let Some((id, idl)) = head.get(pos..).and_then(|b| vint(b, true)) {
        let Some((len, sl)) = head.get(pos + idl..).and_then(|b| vint(b, false)) else {
            break;
        };
        if id == ID_CLUSTER {
            break;
        }
        let body = pos + idl + sl;
        if id == ID_SEEKHEAD
            && let Some(body_bytes) = head.get(body..body.saturating_add(len as usize))
        {
            {
                for (sid, off) in seek_entries(body_bytes) {
                    if interesting(sid) && sid != ID_SEEKHEAD {
                        out.push(Range {
                            start: seg_start + off,
                            // Unknown until read: cover the element header and
                            // a bounded body; trimmed by the per-member cap.
                            len: 256 * 1024,
                        });
                    }
                }
            }
        }
        if interesting(id) {
            out.push(Range {
                start: pos as u64,
                len: (idl + sl) as u64 + len,
            });
        }
        let Some(next) = body.checked_add(len as usize) else {
            break;
        };
        pos = next;
    }
    out.retain(|r| r.start < size);
    out
}

fn seek_entries(mut body: &[u8]) -> Vec<(u64, u64)> {
    let mut out = Vec::new();
    while let Some((id, idl)) = vint(body, true) {
        let Some((len, sl)) = body.get(idl..).and_then(|b| vint(b, false)) else {
            break;
        };
        let start = idl + sl;
        let Some(inner) = body.get(start..start + len as usize) else {
            break;
        };
        if id == ID_SEEK {
            let (mut seek_id, mut seek_pos) = (None, None);
            let mut rest = inner;
            while let Some((cid, cidl)) = vint(rest, true) {
                let Some((clen, csl)) = rest.get(cidl..).and_then(|b| vint(b, false)) else {
                    break;
                };
                let Some(data) = rest.get(cidl + csl..cidl + csl + clen as usize) else {
                    break;
                };
                let number = data.iter().fold(0u64, |acc, b| (acc << 8) | u64::from(*b));
                if cid == ID_SEEKID {
                    seek_id = Some(number);
                } else if cid == ID_SEEKPOS {
                    seek_pos = Some(number);
                }
                rest = &rest[cidl + csl + clen as usize..];
            }
            if let (Some(i), Some(p)) = (seek_id, seek_pos) {
                out.push((i, p));
            }
        }
        body = &body[start + len as usize..];
    }
    out
}

/// MP4: every top-level box header, and `ftyp`/`moov` in full.
async fn mp4_index<R: Reader>(reader: &R, head: &[u8], size: u64) -> Vec<Range> {
    let mut out = Vec::new();
    let mut pos = 0u64;
    for _ in 0..64 {
        if pos + 8 > size {
            break;
        }
        let mut hdr = [0u8; 16];
        let from_head = (pos as usize) + 16 <= head.len();
        if from_head {
            hdr.copy_from_slice(&head[pos as usize..pos as usize + 16]);
        } else {
            let want = 16.min(size - pos) as usize;
            match reader.read(pos, &mut hdr[..want]).await {
                Ok(n) if n >= 8 => {}
                _ => break,
            }
        }
        let small = u64::from(u32::from_be_bytes([hdr[0], hdr[1], hdr[2], hdr[3]]));
        let kind = [hdr[4], hdr[5], hdr[6], hdr[7]];
        let (len, hlen) = match small {
            0 => (size - pos, 8),
            1 => (
                u64::from_be_bytes(hdr[8..16].try_into().unwrap_or_default()),
                16,
            ),
            n => (n, 8),
        };
        if len < hlen {
            break;
        }
        let keep = if &kind == b"ftyp" || &kind == b"moov" {
            len
        } else {
            hlen
        };
        out.push(Range {
            start: pos,
            len: keep,
        });
        pos = match pos.checked_add(len) {
            Some(next) => next,
            None => break,
        };
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    fn store(dir: &Path, member: u64, total: u64) -> ProbeStore {
        ProbeStore::open(dir, member, total).unwrap()
    }

    fn data(start: u64, len: u64) -> (Range, Vec<u8>) {
        (
            Range { start, len },
            (start..start + len).map(|n| n as u8).collect(),
        )
    }

    #[test]
    fn serves_covered_reads_and_refuses_the_rest() {
        let tmp = tempfile::tempdir().unwrap();
        let s = store(tmp.path(), 1 << 20, 1 << 30);
        s.put("k", vec![data(0, 100), data(1000, 50)]).unwrap();
        let mut buf = [0u8; 10];
        assert!(s.read("k", 90, &mut buf));
        assert_eq!(buf[0], 90);
        assert!(!s.read("k", 95, &mut buf), "crosses the range end");
        assert!(s.read("k", 1040, &mut buf));
        assert!(!s.read("other", 0, &mut buf));
    }

    #[test]
    fn member_bound_holds_and_merges_adjacent_ranges() {
        let tmp = tempfile::tempdir().unwrap();
        let s = store(tmp.path(), 150, 1 << 30);
        s.put("k", vec![data(0, 100), data(100, 100), data(5000, 100)])
            .unwrap();
        assert_eq!(s.used_bytes(), 150);
        let mut buf = [0u8; 120];
        assert!(s.read("k", 0, &mut buf), "adjacent ranges merged");
        assert!(!s.read("k", 5000, &mut buf[..10]), "past the bound");
    }

    #[test]
    fn total_bound_evicts_least_recently_used() {
        let tmp = tempfile::tempdir().unwrap();
        let s = store(tmp.path(), 1000, 250);
        s.put("a", vec![data(0, 100)]).unwrap();
        s.put("b", vec![data(0, 100)]).unwrap();
        let mut buf = [0u8; 1];
        assert!(s.read("a", 0, &mut buf), "touch a");
        s.put("c", vec![data(0, 100)]).unwrap();
        assert!(s.used_bytes() <= 250);
        assert!(!s.has("b"), "b was least recently used");
        assert!(s.has("a") && s.has("c"));
    }

    #[test]
    fn survives_reopen() {
        let tmp = tempfile::tempdir().unwrap();
        {
            let s = store(tmp.path(), 1000, 1 << 30);
            s.put("k", vec![data(7, 64)]).unwrap();
        }
        let s = store(tmp.path(), 1000, 1 << 30);
        assert_eq!(s.used_bytes(), 64);
        let mut buf = [0u8; 4];
        assert!(s.read("k", 10, &mut buf));
        assert_eq!(buf, [10, 11, 12, 13]);
    }

    #[test]
    fn ebml_vints() {
        assert_eq!(
            vint(&[0x1A, 0x45, 0xDF, 0xA3], true),
            Some((0x1A45_DFA3, 4))
        );
        assert_eq!(vint(&[0x81], false), Some((1, 1)));
        assert_eq!(vint(&[0x40, 0x02], false), Some((2, 2)));
    }
}
