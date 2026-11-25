//! Release-title parser. Table-driven tests live in `tests/`.

use crate::language::Language;
use crate::quality::{Quality, Resolution, Source, quality_for};
use regex::Regex;
use std::fmt;
use std::sync::LazyLock;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MediaKind {
    /// One or more episodes of one season (`S01E01`, `S01E01E02`, `1x05`).
    Episode,
    /// A whole season (`S01` without an episode).
    SeasonPack,
    /// A dated episode (`2024.01.15`).
    Daily,
    Movie,
}

/// `version` 2 is a PROPER or REPACK, 1 otherwise.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Revision {
    pub version: u8,
    pub proper: bool,
    pub repack: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ParsedRelease {
    pub kind: MediaKind,
    pub title: String,
    pub year: Option<u16>,
    pub season: Option<u32>,
    pub episodes: Vec<u32>,
    /// `(year, month, day)` for a daily release.
    pub air_date: Option<(u16, u8, u8)>,
    pub source: Option<Source>,
    pub resolution: Option<Resolution>,
    pub remux: bool,
    /// `None` when the source/resolution pair has no arr quality, or no
    /// source was named. The filter rejects it.
    pub quality: Option<Quality>,
    pub codec: Option<String>,
    pub group: Option<String>,
    pub revision: Revision,
    pub languages: Vec<Language>,
}

/// A title the parser refuses to place. It never guesses.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ParseFailure {
    Empty,
    /// Absolute episode numbering (anime style). Flagged unsupported.
    AbsoluteNumbering,
    /// A range of seasons (`S01-S03`) or a complete-series pack.
    MultiSeason,
    /// No season/episode, date or year: no slot to put it in.
    NoSlot,
    /// A title is required before the first marker.
    NoTitle,
}

impl fmt::Display for ParseFailure {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Empty => "empty release title",
            Self::AbsoluteNumbering => "absolute episode numbering is not supported",
            Self::MultiSeason => "multi-season pack is not supported",
            Self::NoSlot => "no season/episode, air date or year to place it in",
            Self::NoTitle => "no title before the episode or year marker",
        })
    }
}

impl std::error::Error for ParseFailure {}

fn re(p: &str) -> Regex {
    Regex::new(p).expect("static regex")
}

static EXT: LazyLock<Regex> = LazyLock::new(|| re(r"(?i)\.(mkv|mp4|avi|nzb|m4v|ts)$"));
static TRAILING_TAG: LazyLock<Regex> = LazyLock::new(|| re(r"\s*(\[[^\]]*\]|\(\d\))\s*$"));
static LEADING_TAG: LazyLock<Regex> = LazyLock::new(|| re(r"^\s*\[([^\]]*)\]\s*"));
static EPISODE: LazyLock<Regex> =
    LazyLock::new(|| re(r"\bs(\d{1,2}) ?e(\d{1,3})((?:-e?\d{1,3}|e\d{1,3})*)\b"));
static EPISODE_X: LazyLock<Regex> = LazyLock::new(|| re(r"\b(\d{1,2})x(\d{2,3})\b"));
static MULTI_SEASON: LazyLock<Regex> = LazyLock::new(|| {
    re(r"\bs\d{1,2}-s?\d{1,2}\b|\bseasons? \d{1,2}-\d{1,2}\b|\bcomplete series\b")
});
static SEASON: LazyLock<Regex> = LazyLock::new(|| re(r"\bs(\d{1,2})\b|\bseason ?(\d{1,2})\b"));
static DAILY: LazyLock<Regex> = LazyLock::new(|| re(r"\b((?:19|20)\d{2})[ -](\d{2})[ -](\d{2})\b"));
static ABSOLUTE: LazyLock<Regex> =
    LazyLock::new(|| re(r" - (\d{2,4})(?:v\d)?\b|\bep? ?(\d{2,4})\b"));
static YEAR: LazyLock<Regex> = LazyLock::new(|| re(r"\b((?:19|20)\d{2})\b"));
static RES: LazyLock<Regex> =
    LazyLock::new(|| re(r"\b(2160p|4k|uhd|1080[pi]|720p|576p|480p|360p)\b"));
static REMUX: LazyLock<Regex> = LazyLock::new(|| re(r"\b(remux|bdremux)\b"));
static BLURAY: LazyLock<Regex> =
    LazyLock::new(|| re(r"\b(blu ?-?ray|bd ?-?rip|br ?-?rip|bdremux|bd25|bd50|bdmv)\b"));
static WEBRIP: LazyLock<Regex> = LazyLock::new(|| re(r"\bweb ?-?rip\b"));
static WEBDL: LazyLock<Regex> = LazyLock::new(|| re(r"\b(web ?-?dl|web)\b"));
static HDTV: LazyLock<Regex> = LazyLock::new(|| re(r"\b(hdtv|tvrip)\b"));
static SDTV: LazyLock<Regex> = LazyLock::new(|| re(r"\b(sdtv|pdtv|dsr)\b"));
static DVD: LazyLock<Regex> = LazyLock::new(|| re(r"\b(dvd ?-?rip|dvd ?-?r|dvd|ntsc|pal)\b"));
static UNSUPPORTED_SRC: LazyLock<Regex> = LazyLock::new(|| {
    re(r"\b(cam|hdcam|camrip|ts|hdts|telesync|tc|telecine|workprint|scr|screener|dvdscr)\b")
});
static CODEC: LazyLock<Regex> = LazyLock::new(|| {
    re(r"\b(x ?264|h ?264|avc|x ?265|h ?265|hevc|av1|xvid|divx|vc ?-?1|mpeg ?-?2)\b")
});
static PROPER: LazyLock<Regex> = LazyLock::new(|| re(r"\bproper\b"));
static REPACK: LazyLock<Regex> = LazyLock::new(|| re(r"\b(repack|rerip)\b"));
static GROUP: LazyLock<Regex> = LazyLock::new(|| re(r"-([A-Za-z0-9]+)$"));

/// The latest year read as a release year. A bare number above it in a title
/// (`Blade Runner 2049`) belongs to the title, as Radarr reads it.
const MAX_RELEASE_YEAR: u16 = 2035;

const NOT_GROUPS: &[&str] = &[
    "dl", "hd", "hdtv", "rip", "ray", "ma", "hr", "dts", "dd", "aac", "web", "x264", "x265",
];

const LANGS: &[(&str, Language)] = &[
    (r"multi(?: ?-?audio)?|dual ?-?audio", Language::Multi),
    (r"french|truefrench|vff|vfi|vf2|vfq", Language::French),
    (r"german", Language::German),
    (r"spanish|castellano|latino", Language::Spanish),
    (r"italian", Language::Italian),
    (r"portuguese|brazilian", Language::Portuguese),
    (r"russian", Language::Russian),
    (r"japanese", Language::Japanese),
    (r"korean", Language::Korean),
    (r"chinese|mandarin", Language::Chinese),
    (r"hindi", Language::Hindi),
    (r"dutch", Language::Dutch),
    (r"swedish", Language::Swedish),
    (r"polish", Language::Polish),
    (r"turkish", Language::Turkish),
    (r"english|eng", Language::English),
];

static LANG_RES: LazyLock<Vec<(Regex, Language)>> = LazyLock::new(|| {
    LANGS
        .iter()
        .map(|(p, l)| (re(&format!(r"\b(?:{p})\b")), *l))
        .collect()
});

/// Parse a release title. Fails, with a reason, when it cannot place it.
pub fn parse_release(raw: &str) -> Result<ParsedRelease, ParseFailure> {
    let mut orig = raw.trim().to_string();
    if orig.is_empty() {
        return Err(ParseFailure::Empty);
    }
    orig = EXT.replace(&orig, "").into_owned();
    // Trailing site/hash tags (`[eztv.re]`, `(1)`) go; a bracketed quality
    // token (`[1080p]`, `[BluRay]`) is part of the release and stays.
    while let Some(m) = TRAILING_TAG.find(&orig) {
        let inner = m.as_str().to_ascii_lowercase().replace(['.', '_'], " ");
        if [
            &*RES, &*BLURAY, &*WEBRIP, &*WEBDL, &*HDTV, &*SDTV, &*DVD, &*CODEC,
        ]
        .iter()
        .any(|r| r.is_match(&inner))
        {
            break;
        }
        orig.truncate(m.start());
    }
    let mut anime_group = None;
    let mut lead = 0;
    while let Some(c) = LEADING_TAG.captures(&orig[lead..]) {
        anime_group.get_or_insert_with(|| c[1].to_string());
        lead += c.get(0).map_or(0, |m| m.end());
    }
    let orig = orig[lead..].to_string();
    // Same byte offsets as `orig`: separators and ASCII case only.
    let norm: String = orig
        .chars()
        .map(|c| {
            if c == '.' || c == '_' {
                ' '
            } else {
                c.to_ascii_lowercase()
            }
        })
        .collect();

    if MULTI_SEASON.is_match(&norm) {
        return Err(ParseFailure::MultiSeason);
    }

    // The slot: an episode marker, a date, a season, or (movies) a year.
    let mut kind = None;
    let mut season = None;
    let mut episodes = Vec::new();
    let mut air_date = None;
    let mut slot_at = usize::MAX;
    if let Some(c) = EPISODE.captures(&norm) {
        kind = Some(MediaKind::Episode);
        season = c[1].parse().ok();
        let first: u32 = c[2].parse().unwrap_or(0);
        episodes.push(first);
        let mut last = first;
        let tail = c.get(3).map_or("", |m| m.as_str());
        let mut rest = tail;
        while !rest.is_empty() {
            let range = rest.starts_with('-');
            let body = rest.trim_start_matches('-').trim_start_matches('e');
            let digits: String = body.chars().take_while(char::is_ascii_digit).collect();
            let n: u32 = digits.parse().unwrap_or(0);
            if range && n > last && n - last < 100 {
                episodes.extend(last + 1..=n);
            } else {
                episodes.push(n);
            }
            last = n;
            rest = &body[digits.len()..];
        }
        slot_at = c.get(0).map_or(0, |m| m.start());
    } else if let Some(c) = EPISODE_X.captures(&norm) {
        kind = Some(MediaKind::Episode);
        season = c[1].parse().ok();
        episodes.push(c[2].parse().unwrap_or(0));
        slot_at = c.get(0).map_or(0, |m| m.start());
    } else if let Some(c) = DAILY.captures(&norm) {
        let (y, m, d): (u16, u8, u8) = (
            c[1].parse().unwrap_or(0),
            c[2].parse().unwrap_or(0),
            c[3].parse().unwrap_or(0),
        );
        if (1..=12).contains(&m) && (1..=31).contains(&d) {
            kind = Some(MediaKind::Daily);
            air_date = Some((y, m, d));
            slot_at = c.get(0).map_or(0, |m| m.start());
        }
    }
    if kind.is_none()
        && let Some(c) = SEASON.captures(&norm)
    {
        kind = Some(MediaKind::SeasonPack);
        season = c.get(1).or(c.get(2)).and_then(|m| m.as_str().parse().ok());
        slot_at = c.get(0).map_or(0, |m| m.start());
    }

    let quality_at = [
        &*RES, &*REMUX, &*BLURAY, &*WEBRIP, &*WEBDL, &*HDTV, &*SDTV, &*DVD, &*CODEC, &*PROPER,
        &*REPACK,
    ]
    .iter()
    .filter_map(|r| r.find(&norm).map(|m| m.start()))
    .min()
    .unwrap_or(usize::MAX);
    let cut = slot_at.min(quality_at);

    // Year: the last one (not at the very start) before the first marker.
    let years = || {
        YEAR.find_iter(&norm)
            .filter(|m| m.start() > 0 && m.start() < cut)
    };
    let year_hit = years()
        .filter(|m| {
            m.as_str()
                .parse::<u16>()
                .is_ok_and(|y| y <= MAX_RELEASE_YEAR)
        })
        .last();
    // A too-late "year" followed by a source or resolution marker is a title
    // number in a movie name: the release is a yearless movie, not a guess.
    let title_number = year_hit.is_none()
        && kind.is_none()
        && quality_at != usize::MAX
        && years().next().is_some();
    let year = year_hit.and_then(|m| m.as_str().parse::<u16>().ok());
    let title_end = year_hit.map_or(cut, |m| m.start()).min(cut);

    if kind.is_none() {
        if year.is_some() || title_number {
            kind = Some(MediaKind::Movie);
        } else if anime_group.is_some() || ABSOLUTE.is_match(&norm) {
            return Err(ParseFailure::AbsoluteNumbering);
        } else {
            return Err(ParseFailure::NoSlot);
        }
    }
    let kind = kind.unwrap_or(MediaKind::Movie);

    let title = clean_title(&orig[..title_end.min(orig.len())]);
    if title.is_empty() {
        return Err(ParseFailure::NoTitle);
    }
    let tail = &norm[title_end.min(norm.len())..];

    let remux = REMUX.is_match(tail);
    // `-TS` at the end is the release group, not a telesync.
    let src_tail = GROUP.replace(tail, "");
    let source = if UNSUPPORTED_SRC.is_match(&src_tail) && !BLURAY.is_match(tail) {
        None
    } else if BLURAY.is_match(tail) || remux {
        Some(Source::Bluray)
    } else if WEBRIP.is_match(tail) {
        Some(Source::WebRip)
    } else if WEBDL.is_match(tail) {
        Some(Source::WebDl)
    } else if HDTV.is_match(tail) || SDTV.is_match(tail) {
        Some(Source::Hdtv) // a bare SDTV/PDTV has no resolution: see `sdtv`
    } else if DVD.is_match(tail) {
        Some(Source::Dvd)
    } else {
        None
    };
    let sdtv = SDTV.is_match(tail) && !HDTV.is_match(tail);
    let resolution = RES.captures(tail).and_then(|c| match &c[1] {
        "2160p" | "4k" | "uhd" => Some(Resolution::R2160),
        "1080p" | "1080i" => Some(Resolution::R1080),
        "720p" => Some(Resolution::R720),
        "576p" => Some(Resolution::R576),
        "480p" => Some(Resolution::R480),
        _ => None, // 360p has no arr quality
    });
    let quality = source.and_then(|s| quality_for(s, if sdtv { None } else { resolution }, remux));
    let codec = CODEC.find(tail).map(|m| {
        match m.as_str().replace([' ', '-'], "").as_str() {
            "x264" | "h264" | "avc" => "h264",
            "x265" | "h265" | "hevc" => "h265",
            "av1" => "av1",
            "xvid" | "divx" => "xvid",
            "vc1" => "vc1",
            _ => "mpeg2",
        }
        .to_string()
    });

    let group = release_group(&orig, title_end).or(anime_group);
    let proper = PROPER.is_match(tail);
    let repack = REPACK.is_match(tail);
    let languages = LANG_RES
        .iter()
        .filter(|(r, _)| r.is_match(tail))
        .map(|(_, l)| *l)
        .collect();

    Ok(ParsedRelease {
        kind,
        title,
        year,
        season,
        episodes,
        air_date,
        source,
        resolution,
        remux,
        quality,
        codec,
        group,
        revision: Revision {
            version: if proper || repack { 2 } else { 1 },
            proper,
            repack,
        },
        languages,
    })
}

fn clean_title(s: &str) -> String {
    let s: String = s
        .chars()
        .map(|c| if c == '.' || c == '_' { ' ' } else { c })
        .collect();
    let s = s.split_whitespace().collect::<Vec<_>>().join(" ");
    s.trim_matches(|c: char| c == '-' || c == '(' || c == '[' || c.is_whitespace())
        .to_string()
}

fn release_group(orig: &str, after: usize) -> Option<String> {
    let c = GROUP.captures(orig)?;
    let m = c.get(0)?;
    if m.start() < after {
        return None;
    }
    let g = c[1].to_string();
    if NOT_GROUPS.contains(&g.to_ascii_lowercase().as_str()) {
        return None;
    }
    Some(g)
}

impl ParsedRelease {
    /// Canonical one-line form used by the corpus files:
    /// `kind|title|year|slot|quality|codec|group|rev|langs`.
    pub fn summary(&self) -> String {
        let slot = match (&self.kind, self.season, self.air_date) {
            (MediaKind::Daily, _, Some((y, m, d))) => format!("{y:04}-{m:02}-{d:02}"),
            (MediaKind::Episode, Some(s), _) => {
                let e: Vec<String> = self.episodes.iter().map(u32::to_string).collect();
                format!("S{s}E{}", e.join("+"))
            }
            (MediaKind::SeasonPack, Some(s), _) => format!("S{s}"),
            _ => "-".into(),
        };
        let kind = match self.kind {
            MediaKind::Episode => "ep",
            MediaKind::SeasonPack => "season",
            MediaKind::Daily => "daily",
            MediaKind::Movie => "movie",
        };
        let langs: Vec<&str> = self.languages.iter().map(|l| l.name()).collect();
        format!(
            "{kind}|{}|{}|{slot}|{}|{}|{}|{}|{}",
            self.title,
            self.year.map_or("-".into(), |y| y.to_string()),
            self.quality.map_or("-", |q| q.name),
            self.codec.as_deref().unwrap_or("-"),
            self.group.as_deref().unwrap_or("-"),
            self.revision.version,
            if langs.is_empty() {
                "-".into()
            } else {
                langs.join("+")
            },
        )
    }
}
