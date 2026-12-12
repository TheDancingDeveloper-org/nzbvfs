//! Real names for an obfuscated posting, from its PAR2 set (ED-1 done-when 4).
//!
//! An obfuscated posting names its volumes with random stems and often no
//! extension, so the engine, which classifies files by name, sees no archive
//! at all. The PAR2 set still carries every file's real name, with the MD5 of
//! its first 16 KiB. This pass, run before `Engine::open_named`, reads the
//! PAR2 file descriptions, hashes the head of each unrecognised file and
//! gives the matches their real names back in the NZB, the way SABnzbd's
//! deobfuscation does. Files with a recognisable name are left alone, and a
//! posting without PAR2 is returned unchanged.

use std::collections::HashMap;

use futures_util::{StreamExt, TryStreamExt, stream};
use md5::{Digest, Md5};
use nzbvfs_engine::{ArticleError, ByteSource, SizeHint, subject_name};
use nzbvfs_nzb::Nzb;

/// Bytes the PAR2 16 KiB hash covers.
const HASH16K: usize = 16 * 1024;
/// Unrecognised file heads fetched at once.
const HEAD_CONCURRENCY: usize = 8;
/// Largest PAR2 file read whole while looking for file descriptions.
const MAX_PAR2_BYTES: u64 = 8 * 1024 * 1024;
const PACKET_MAGIC: &[u8; 8] = b"PAR2\0PKT";
const FILE_DESC: &[u8; 16] = b"PAR 2.0\0FileDesc";

/// One PAR2 file description.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FileDesc {
    pub name: String,
    pub hash16k: [u8; 16],
    pub length: u64,
}

/// Every file description in a PAR2 byte stream. Malformed packets end the
/// scan; checksums are not verified (a wrong name would only fail to open).
pub fn file_descs(data: &[u8]) -> Vec<FileDesc> {
    let mut out: Vec<FileDesc> = Vec::new();
    let mut at = 0usize;
    while let Some(found) = find(&data[at..], PACKET_MAGIC) {
        let start = at + found;
        let Some(header) = data.get(start..start + 64) else {
            break;
        };
        let length = u64::from_le_bytes(header[8..16].try_into().unwrap_or_default());
        let Ok(length) = usize::try_from(length) else {
            break;
        };
        if length < 64 || !length.is_multiple_of(4) {
            at = start + 8;
            continue;
        }
        let Some(packet) = data.get(start..start + length) else {
            break;
        };
        if &packet[48..64] == FILE_DESC && packet.len() >= 64 + 56 {
            let body = &packet[64..];
            let mut hash16k = [0u8; 16];
            hash16k.copy_from_slice(&body[32..48]);
            let file_length = u64::from_le_bytes(body[48..56].try_into().unwrap_or_default());
            let name = String::from_utf8_lossy(&body[56..])
                .trim_end_matches('\0')
                .to_string();
            let desc = FileDesc {
                name,
                hash16k,
                length: file_length,
            };
            if !desc.name.is_empty() && !out.contains(&desc) {
                out.push(desc);
            }
        }
        at = start + length;
    }
    out
}

fn find(haystack: &[u8], needle: &[u8]) -> Option<usize> {
    haystack.windows(needle.len()).position(|w| w == needle)
}

fn extension(name: &str) -> Option<String> {
    name.rsplit_once('.')
        .map(|(_, ext)| ext.to_ascii_lowercase())
        .filter(|ext| !ext.is_empty())
}

fn is_par2_name(name: &str) -> bool {
    extension(name).as_deref() == Some("par2")
}

/// Whether a name says what the file is: media, an archive volume, PAR2 or a
/// known side file. Anything else is treated as obfuscated.
fn is_recognised(name: &str) -> bool {
    let Some(ext) = extension(name) else {
        return false;
    };
    matches!(
        ext.as_str(),
        "mkv"
            | "mp4"
            | "m4v"
            | "avi"
            | "mov"
            | "ts"
            | "m2ts"
            | "wmv"
            | "webm"
            | "mpg"
            | "mpeg"
            | "iso"
            | "rar"
            | "7z"
            | "zip"
            | "par2"
            | "nfo"
            | "srt"
            | "sfv"
            | "txt"
            | "jpg"
            | "png"
    ) || (ext.len() == 3
        && (ext.starts_with('r') && ext[1..].bytes().all(|b| b.is_ascii_digit())
            || ext.bytes().all(|b| b.is_ascii_digit())))
}

/// Fetch up to `limit` decoded bytes from the start of NZB file `index`.
async fn head<S: ByteSource>(
    source: &S,
    nzb: &Nzb,
    index: usize,
    limit: u64,
) -> Result<Vec<u8>, ArticleError> {
    let mut out = Vec::new();
    for segment in &nzb.files[index].segments {
        if out.len() as u64 >= limit {
            break;
        }
        let decoded = source
            .fetch(&segment.message_id, SizeHint::encoded(segment.bytes))
            .await?;
        out.extend_from_slice(&decoded.data);
    }
    out.truncate(limit as usize);
    Ok(out)
}

fn encoded_size(nzb: &Nzb, index: usize) -> u64 {
    nzb.files[index].segments.iter().map(|s| s.bytes).sum()
}

/// Give obfuscated files their real names from the posting's PAR2 set.
/// Returns how many files were renamed. A provider error is returned; a
/// posting this cannot help is returned unchanged with 0.
pub async fn deobfuscate<S: ByteSource>(source: &S, nzb: &mut Nzb) -> Result<usize, ArticleError> {
    let names: Vec<String> = nzb.files.iter().map(|f| subject_name(&f.subject)).collect();
    let unknown: Vec<usize> = (0..names.len())
        .filter(|&i| !is_recognised(&names[i]) && !nzb.files[i].segments.is_empty())
        .collect();
    if unknown.is_empty() {
        return Ok(0);
    }

    // The heads of the unrecognised files: hashed below, and a PAR2 posted
    // under a random name shows itself by its magic.
    // Fetched HEAD_CONCURRENCY at a time: a fully obfuscated posting has
    // dozens of volumes, and one head after another left intake idle.
    let shared: &Nzb = nzb;
    let heads: HashMap<usize, Vec<u8>> = stream::iter(unknown.iter().copied())
        .map(|index| async move {
            head(source, shared, index, HASH16K as u64)
                .await
                .map(|bytes| (index, bytes))
        })
        .buffer_unordered(HEAD_CONCURRENCY)
        .try_collect()
        .await?;
    let mut par2: Vec<usize> = (0..names.len())
        .filter(|&i| {
            is_par2_name(&names[i])
                || heads
                    .get(&i)
                    .is_some_and(|head| head.starts_with(PACKET_MAGIC))
        })
        .collect();
    if par2.is_empty() {
        return Ok(0);
    }
    // The index file is the smallest; any volume repeats the descriptions.
    par2.sort_by_key(|&i| encoded_size(nzb, i));
    let mut descs = Vec::new();
    for &index in &par2 {
        if encoded_size(nzb, index) > MAX_PAR2_BYTES {
            continue;
        }
        let bytes = head(source, nzb, index, MAX_PAR2_BYTES).await?;
        descs = file_descs(&bytes);
        if !descs.is_empty() {
            break;
        }
    }
    if descs.is_empty() {
        return Ok(0);
    }

    let mut renamed = 0;
    for &index in &unknown {
        if par2.contains(&index) {
            continue;
        }
        let head = &heads[&index];
        let matches: Vec<&FileDesc> = descs
            .iter()
            .filter(|desc| {
                let covered = (desc.length as usize).min(HASH16K);
                head.len() >= covered && Md5::digest(&head[..covered]).as_slice() == desc.hash16k
            })
            .collect();
        // Two descriptions with one head hash cannot be told apart by it.
        let [desc] = matches[..] else {
            continue;
        };
        let name = desc.name.replace('"', "");
        if name.is_empty() || name.contains('/') || name.contains('\\') {
            continue;
        }
        log::info!(
            "nzbvfs-ready: deobfuscated {:?} -> {name:?} from PAR2",
            names[index]
        );
        nzb.files[index].subject =
            format!("\"{name}\" yEnc (1/{})", nzb.files[index].segments.len());
        renamed += 1;
    }
    Ok(renamed)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn packet(kind: &[u8; 16], body: &[u8]) -> Vec<u8> {
        let mut p = Vec::new();
        p.extend_from_slice(PACKET_MAGIC);
        p.extend_from_slice(&((64 + body.len()) as u64).to_le_bytes());
        p.extend_from_slice(&[0u8; 32]);
        p.extend_from_slice(kind);
        p.extend_from_slice(body);
        p
    }

    fn desc(name: &str, hash: u8, length: u64) -> Vec<u8> {
        let mut body = vec![0u8; 32];
        body.extend_from_slice(&[hash; 16]);
        body.extend_from_slice(&length.to_le_bytes());
        let mut name = name.as_bytes().to_vec();
        while !name.len().is_multiple_of(4) {
            name.push(0);
        }
        body.extend_from_slice(&name);
        packet(FILE_DESC, &body)
    }

    #[test]
    fn file_descriptions_are_read_and_deduplicated() {
        let mut data = b"junk".to_vec();
        data.extend(desc("Movie.part1.rar", 1, 100));
        data.extend(packet(b"PAR 2.0\0Main\0\0\0\0", &[0u8; 12]));
        data.extend(desc("Movie.part2.rar", 2, 50));
        data.extend(desc("Movie.part1.rar", 1, 100));
        let descs = file_descs(&data);
        assert_eq!(descs.len(), 2);
        assert_eq!(descs[0].name, "Movie.part1.rar");
        assert_eq!(descs[0].hash16k, [1; 16]);
        assert_eq!(descs[1].length, 50);
    }

    #[test]
    fn names_with_a_known_extension_are_not_obfuscated() {
        assert!(is_recognised("Movie.part01.rar"));
        assert!(is_recognised("Movie.r07"));
        assert!(is_recognised("Movie.7z.001"));
        assert!(is_recognised("Movie.mkv"));
        assert!(!is_recognised("a1b2c3d4e5f6"));
        assert!(!is_recognised("a1b2c3.bin"));
    }

    /// Records the most fetches in flight at once; every fetch fails after a
    /// short wait, so the pass stops after the first wave.
    #[derive(Default)]
    struct Wide {
        now: std::sync::atomic::AtomicUsize,
        peak: std::sync::atomic::AtomicUsize,
    }

    impl ByteSource for Wide {
        async fn fetch(
            &self,
            _id: &nzbvfs_nzb::MessageId,
            _hint: SizeHint,
        ) -> Result<nzbvfs_engine::Decoded, ArticleError> {
            use std::sync::atomic::Ordering::SeqCst;
            let now = self.now.fetch_add(1, SeqCst) + 1;
            self.peak.fetch_max(now, SeqCst);
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
            self.now.fetch_sub(1, SeqCst);
            Err(ArticleError::Timeout)
        }
    }

    #[tokio::test]
    async fn unknown_heads_are_fetched_concurrently_and_bounded() {
        let mut xml = String::from(
            "<?xml version=\"1.0\"?><nzb xmlns=\"http://www.newzbin.com/DTD/2003/nzb\">",
        );
        for i in 0..20 {
            xml.push_str(&format!(
                "<file poster=\"p\" date=\"0\" subject=\"&quot;{i:032x}&quot; yEnc (1/1)\">\
                 <groups><group>a.b</group></groups><segments>\
                 <segment bytes=\"100\" number=\"1\">h{i}@x</segment></segments></file>"
            ));
        }
        xml.push_str("</nzb>");
        let mut nzb = Nzb::parse_bytes(xml.as_bytes()).unwrap();
        let source = Wide::default();
        let result = deobfuscate(&source, &mut nzb).await;
        assert!(matches!(result, Err(ArticleError::Timeout)), "{result:?}");
        assert_eq!(
            source.peak.load(std::sync::atomic::Ordering::SeqCst),
            HEAD_CONCURRENCY
        );
    }
}
