//! What a release is, from its NZB names and the bytes of its first article.
//!
//! Names are a hint and, for the POC's hostile posts, sometimes a lie. The
//! first article decides the format; the name only says where to look first.
//! PAR2 and archive names go through Atlas's own parsers so nzbvfs and Atlas
//! agree on what a `.par2`, `.partNN.rar` or `.7z.NNN` is.

use atlas::archive;
use atlas::parity;
use nzbvfs_nzb::Nzb;

use crate::error::OpenError;
use crate::source::{ByteSource, SizeHint};

/// The top-level classification. `Rar4`, `Rar5` and `SevenZip` are the
/// containers this MVP can serve stored members from; `Zip` is recognised but
/// not served yet; `Par2` means a release that is parity data only.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ReleaseKind {
    Par2,
    Rar4,
    Rar5,
    SevenZip,
    Zip,
    Plain,
    Other,
}

impl ReleaseKind {
    pub fn as_str(self) -> &'static str {
        match self {
            ReleaseKind::Par2 => "par2",
            ReleaseKind::Rar4 => "rar4",
            ReleaseKind::Rar5 => "rar5",
            ReleaseKind::SevenZip => "7z",
            ReleaseKind::Zip => "zip",
            ReleaseKind::Plain => "plain",
            ReleaseKind::Other => "other",
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum NameClass {
    Par2,
    Rar { part: u32 },
    SevenZip { part: u32 },
    Zip { part: u32 },
    Plain,
    Other,
}

/// The NZB files sorted by what their names claim.
#[derive(Clone, Debug, Default)]
pub(crate) struct Analysis {
    pub par2: Vec<usize>,
    pub rar: Vec<(u32, usize)>,
    pub sevenz: Vec<(u32, usize)>,
    pub zip: Vec<(u32, usize)>,
    pub plain: Vec<usize>,
    pub other: Vec<usize>,
}

impl Analysis {
    pub fn is_empty(&self) -> bool {
        self.par2.is_empty()
            && self.rar.is_empty()
            && self.sevenz.is_empty()
            && self.zip.is_empty()
            && self.plain.is_empty()
            && self.other.is_empty()
    }

    pub fn first_archive(&self) -> Option<(ArchiveName, usize)> {
        let candidates = [
            self.rar
                .first()
                .map(|(part, index)| (ArchiveName::Rar { part: *part }, *index)),
            self.sevenz
                .first()
                .map(|(part, index)| (ArchiveName::SevenZip { part: *part }, *index)),
            self.zip
                .first()
                .map(|(part, index)| (ArchiveName::Zip { part: *part }, *index)),
        ];
        candidates
            .into_iter()
            .flatten()
            .min_by_key(|(name, _)| name.part())
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ArchiveName {
    Rar { part: u32 },
    SevenZip { part: u32 },
    Zip { part: u32 },
}

impl ArchiveName {
    fn part(self) -> u32 {
        match self {
            ArchiveName::Rar { part }
            | ArchiveName::SevenZip { part }
            | ArchiveName::Zip { part } => part,
        }
    }
}

/// Classify the NZB's files by name, without fetching anything.
pub(crate) fn analyse(nzb: &Nzb) -> Analysis {
    let mut analysis = Analysis::default();
    for (index, file) in nzb.files.iter().enumerate() {
        let name = subject_name(&file.subject);
        match classify_name(&name) {
            NameClass::Par2 => analysis.par2.push(index),
            NameClass::Rar { part } => analysis.rar.push((part, index)),
            NameClass::SevenZip { part } => analysis.sevenz.push((part, index)),
            NameClass::Zip { part } => analysis.zip.push((part, index)),
            NameClass::Plain => analysis.plain.push(index),
            NameClass::Other => analysis.other.push(index),
        }
    }
    // Real Usenet NZBs occasionally list the same `<file>` entry twice; the
    // engine sums them as separate volumes and rejects the release. Keep the
    // best copy per normalized name: more segments wins, then larger encoded
    // total, then earlier index.
    dedup_archive(&mut analysis.rar, nzb);
    dedup_archive(&mut analysis.sevenz, nzb);
    dedup_archive(&mut analysis.zip, nzb);
    analysis.rar.sort_by_key(|(part, _)| *part);
    analysis.sevenz.sort_by_key(|(part, _)| *part);
    analysis.zip.sort_by_key(|(part, _)| *part);
    analysis
}

fn dedup_archive(entries: &mut Vec<(u32, usize)>, nzb: &Nzb) {
    if entries.len() < 2 {
        return;
    }
    let score = |index: usize| -> (usize, u64) {
        let file = &nzb.files[index];
        let segments = file.segments.len();
        let bytes: u64 = file.segments.iter().map(|s| s.bytes).sum();
        (segments, bytes)
    };
    let mut best: std::collections::HashMap<String, (u32, usize)> =
        std::collections::HashMap::new();
    let mut order: Vec<String> = Vec::new();
    for (part, index) in entries.iter().copied() {
        let key = subject_name(&nzb.files[index].subject).to_ascii_lowercase();
        match best.get(&key).copied() {
            Some((_, existing)) => {
                if score(index) > score(existing) {
                    best.insert(key, (part, index));
                }
            }
            None => {
                order.push(key.clone());
                best.insert(key, (part, index));
            }
        }
    }
    *entries = order.into_iter().map(|key| best[&key]).collect();
}

/// Classify a release, confirming the name with the first article's bytes.
///
/// This is the public answer to done-when item 1; `Engine::open` performs the
/// same decision while it already has the first article, so it does not fetch
/// twice.
pub async fn classify<S: ByteSource>(nzb: &Nzb, source: &S) -> Result<ReleaseKind, OpenError> {
    let analysis = analyse(nzb);
    if let Some((_name, index)) = analysis.first_archive() {
        let head = first_article(source, nzb, index).await?;
        return Ok(match archive::identify(&head) {
            archive::Format::Rar4 => ReleaseKind::Rar4,
            archive::Format::Rar5 => ReleaseKind::Rar5,
            archive::Format::SevenZip => ReleaseKind::SevenZip,
            archive::Format::Zip => ReleaseKind::Zip,
            _ => ReleaseKind::Other,
        });
    }
    if let Some(&index) = analysis.plain.first() {
        let head = first_article(source, nzb, index).await?;
        return Ok(match archive::identify(&head) {
            archive::Format::Rar4 => ReleaseKind::Rar4,
            archive::Format::Rar5 => ReleaseKind::Rar5,
            archive::Format::SevenZip => ReleaseKind::SevenZip,
            archive::Format::Zip => ReleaseKind::Zip,
            archive::Format::Par2 => ReleaseKind::Par2,
            _ => ReleaseKind::Plain,
        });
    }
    if let Some(&index) = analysis.par2.first() {
        let head = first_article(source, nzb, index).await?;
        return Ok(match parity::format_of(&head) {
            Some(parity::ParFormat::Par2) => ReleaseKind::Par2,
            _ => ReleaseKind::Other,
        });
    }
    if !analysis.other.is_empty() {
        return Ok(ReleaseKind::Other);
    }
    Err(OpenError::Nzb {
        detail: "NZB has no files".into(),
    })
}

async fn first_article<S: ByteSource>(
    source: &S,
    nzb: &Nzb,
    index: usize,
) -> Result<Vec<u8>, OpenError> {
    let file = nzb.files.get(index).ok_or_else(|| OpenError::Nzb {
        detail: format!("file index {index} is outside the NZB"),
    })?;
    let segment = file.segments.first().ok_or_else(|| OpenError::Nzb {
        detail: format!("file {:?} has no segments", file.subject),
    })?;
    let decoded = source
        .fetch(&segment.message_id, SizeHint::encoded(segment.bytes))
        .await?;
    Ok(decoded.data.to_vec())
}

/// The name a subject carries. Quoted names win (the common `"name.rar"`),
/// then the last token that looks like a file name; yEnc's own `name=` is
/// deliberately not consulted.
pub fn subject_name(subject: &str) -> String {
    let subject = subject.trim();
    if subject.is_empty() {
        return String::new();
    }
    if let Some(quoted) = quoted_name(subject) {
        return quoted;
    }
    let tokens: Vec<&str> = subject.split_whitespace().collect();
    for token in tokens.iter().rev() {
        let cleaned = trim_token(token);
        if looks_like_file(cleaned) {
            return cleaned.to_string();
        }
    }
    for token in tokens.iter().rev() {
        let cleaned = trim_token(token);
        if cleaned.contains('.') {
            return cleaned.to_string();
        }
    }
    trim_token(tokens.first().copied().unwrap_or_default()).to_string()
}

fn quoted_name(subject: &str) -> Option<String> {
    let mut candidates = Vec::new();
    let mut chars = subject.char_indices();
    while let Some((start, ch)) = chars.next() {
        if ch != '"' {
            continue;
        }
        let value_start = start + ch.len_utf8();
        for (end, next) in chars.by_ref() {
            if next == '"' {
                if let Some(value) = subject.get(value_start..end) {
                    let cleaned = trim_token(value);
                    if looks_like_file(cleaned) {
                        candidates.push(cleaned.to_string());
                    }
                }
                break;
            }
        }
    }
    candidates.pop()
}

fn trim_token(token: &str) -> &str {
    token.trim_matches(|ch: char| {
        matches!(
            ch,
            '"' | '\'' | '(' | ')' | '[' | ']' | '{' | '}' | '<' | '>' | ',' | ';' | ':'
        )
    })
}

fn looks_like_file(name: &str) -> bool {
    extension(name).is_some_and(|ext| {
        is_media_extension(ext)
            || is_archive_extension(ext)
            || matches!(
                ext,
                "par2" | "nfo" | "srt" | "sub" | "idx" | "txt" | "jpg" | "png"
            )
    })
}

fn extension(name: &str) -> Option<&str> {
    name.rsplit_once('.').map(|(_, ext)| ext)
}

pub(crate) fn is_media_extension(ext: &str) -> bool {
    matches!(
        ext.to_ascii_lowercase().as_str(),
        "mkv"
            | "mp4"
            | "m4v"
            | "avi"
            | "mov"
            | "ts"
            | "m2ts"
            | "wmv"
            | "flv"
            | "webm"
            | "mpg"
            | "mpeg"
            | "iso"
            | "vob"
            | "mka"
            | "mks"
            | "srt"
            | "ass"
            | "ssa"
    )
}

fn is_archive_extension(ext: &str) -> bool {
    let lower = ext.to_ascii_lowercase();
    matches!(lower.as_str(), "rar" | "7z" | "zip")
        || (lower.len() == 3
            && lower.starts_with('r')
            && lower[1..].chars().all(|c| c.is_ascii_digit()))
        || (lower.len() == 3 && lower.chars().all(|c| c.is_ascii_digit()))
}

/// Split `.partNN.rar`, `.rNN`, `.7z.NNN`, `.zip.NNN` and plain names into a
/// class and a volume number.
pub(crate) fn classify_name(name: &str) -> NameClass {
    if name.is_empty() {
        return NameClass::Other;
    }
    if parity::par2_name(name).is_some() {
        return NameClass::Par2;
    }
    let lower = name.to_ascii_lowercase();

    if let Some(rest) = lower.strip_suffix(".rar") {
        if let Some((_, digits)) = rest.rsplit_once(".part")
            && let Ok(part) = digits.parse::<u32>()
        {
            return NameClass::Rar { part };
        }
        return NameClass::Rar { part: 0 };
    }
    if let Some(ext) = extension(&lower)
        && ext.len() == 3
        && ext.starts_with('r')
        && ext[1..].chars().all(|c| c.is_ascii_digit())
        && let Ok(part) = ext[1..].parse::<u32>()
    {
        return NameClass::Rar { part: part + 1 };
    }
    if let Some(rest) = lower.strip_suffix(".7z") {
        let _ = rest;
        return NameClass::SevenZip { part: 0 };
    }
    if let Some((stem, ext)) = lower.rsplit_once('.')
        && stem.ends_with(".7z")
        && ext.chars().all(|c| c.is_ascii_digit())
        && let Ok(part) = ext.parse::<u32>()
    {
        return NameClass::SevenZip { part };
    }
    if lower.ends_with(".zip") {
        return NameClass::Zip { part: 0 };
    }
    if let Some((stem, ext)) = lower.rsplit_once('.')
        && stem.ends_with(".zip")
        && ext.chars().all(|c| c.is_ascii_digit())
        && let Ok(part) = ext.parse::<u32>()
    {
        return NameClass::Zip { part };
    }
    if extension(&lower).is_some_and(is_media_extension) {
        return NameClass::Plain;
    }
    NameClass::Other
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn names_are_read_the_way_posters_write_them() {
        assert_eq!(
            subject_name("[1/5] - \"Show.S01E01.rar\" yEnc (1/50)"),
            "Show.S01E01.rar"
        );
        assert_eq!(subject_name("Show.S01E01.mkv"), "Show.S01E01.mkv");
        assert_eq!(
            subject_name("Show.S01E01.part03.rar (3/9)"),
            "Show.S01E01.part03.rar"
        );
    }

    fn mk_file(subject: &str, segments: &[(u32, u64, &str)]) -> nzbvfs_nzb::NzbFile {
        use nzbvfs_nzb::{MessageId, NzbSegment};
        nzbvfs_nzb::NzbFile {
            poster: String::new(),
            date: String::new(),
            posted_at: None,
            subject: subject.to_string(),
            groups: Vec::new(),
            segments: segments
                .iter()
                .map(|(number, bytes, id)| NzbSegment {
                    bytes: *bytes,
                    number: *number,
                    message_id: MessageId::new(*id),
                })
                .collect(),
        }
    }

    #[test]
    fn analyse_dedups_identical_archive_entries() {
        let nzb = nzbvfs_nzb::Nzb {
            files: vec![
                mk_file(
                    "\"Show.part1.rar\"",
                    &[(1, 100, "<a1@n>"), (2, 100, "<a2@n>")],
                ),
                mk_file(
                    "\"Show.part1.rar\"",
                    &[(1, 100, "<b1@n>"), (2, 100, "<b2@n>")],
                ),
                mk_file("\"Show.part2.rar\"", &[(1, 100, "<c1@n>")]),
                mk_file(
                    "\"Show.part2.rar\"",
                    &[(1, 100, "<d1@n>"), (2, 100, "<d2@n>")],
                ),
            ],
            password: None,
        };
        let analysis = analyse(&nzb);
        assert_eq!(analysis.rar.len(), 2);
        // part1: both copies tie on segments and bytes — keep the first.
        assert_eq!(analysis.rar[0], (1, 0));
        // part2: the second copy has more segments, keep it.
        assert_eq!(analysis.rar[1], (2, 3));
    }

    #[test]
    fn classification_splits_par2_archives_plain_and_other() {
        assert_eq!(classify_name("Show.par2"), NameClass::Par2);
        assert_eq!(classify_name("Show.vol000+02.par2"), NameClass::Par2);
        assert_eq!(classify_name("Show.part1.rar"), NameClass::Rar { part: 1 });
        assert_eq!(classify_name("Show.rar"), NameClass::Rar { part: 0 });
        assert_eq!(classify_name("Show.r00"), NameClass::Rar { part: 1 });
        assert_eq!(classify_name("Show.7z"), NameClass::SevenZip { part: 0 });
        assert_eq!(
            classify_name("Show.7z.003"),
            NameClass::SevenZip { part: 3 }
        );
        assert_eq!(classify_name("Show.zip.002"), NameClass::Zip { part: 2 });
        assert_eq!(classify_name("Show.S01E01.mkv"), NameClass::Plain);
        assert_eq!(classify_name("Show.S01E01.nfo"), NameClass::Other);
    }
}
