//! Sonarr/Radarr quality names and ids, one built-in table per arr.

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Source {
    Hdtv,
    WebDl,
    WebRip,
    Bluray,
    Dvd,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum Resolution {
    R480,
    R576,
    R720,
    R1080,
    R2160,
}

impl Resolution {
    pub fn pixels(self) -> u32 {
        match self {
            Self::R480 => 480,
            Self::R576 => 576,
            Self::R720 => 720,
            Self::R1080 => 1080,
            Self::R2160 => 2160,
        }
    }
}

/// Which arr a profile or `/parse` reply came from. Their quality tables
/// differ (remux most of all), so each has its own.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum App {
    Sonarr,
    Radarr,
}

/// An id this crate has not verified against a live arr. Never matched by id:
/// the quality is found by its name in the arr's own profile.
pub const UNVERIFIED_ID: i64 = -1;

/// One arr quality: the id and name the arr uses in a profile.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct Quality {
    pub id: i64,
    pub name: &'static str,
}

const fn q(id: i64, name: &'static str) -> Quality {
    Quality { id, name }
}

/// Sonarr v3/v4 `/api/v3/qualitydefinition`.
const SONARR_TABLE: &[Quality] = &[
    q(1, "SDTV"),
    q(2, "DVD"),
    q(3, "WEBDL-1080p"),
    q(4, "HDTV-720p"),
    q(5, "WEBDL-720p"),
    q(6, "Bluray-720p"),
    q(7, "Bluray-1080p"),
    q(8, "WEBDL-480p"),
    q(9, "HDTV-1080p"),
    q(12, "WEBRip-480p"),
    q(13, "Bluray-480p"),
    q(14, "WEBRip-720p"),
    q(15, "WEBRip-1080p"),
    q(16, "HDTV-2160p"),
    q(17, "WEBRip-2160p"),
    q(18, "WEBDL-2160p"),
    q(19, "Bluray-2160p"),
    q(20, "Bluray-1080p Remux"),
    q(21, "Bluray-2160p Remux"),
    q(22, "Bluray-576p"),
];

/// Radarr. Written from the brief, not from a live Radarr: the remux entries
/// (30/31, "Remux-1080p"/"Remux-2160p") and the ids shared with Sonarr are as
/// the operator stated them; Radarr's Bluray-480p/576p ids are not known here,
/// so they carry [`UNVERIFIED_ID`]. The profile filter does not rely on this
/// table: it matches by the id and name the arr itself sends, and reports a
/// disagreement as a [`crate::TableMismatch`].
const RADARR_TABLE: &[Quality] = &[
    q(1, "SDTV"),
    q(2, "DVD"),
    q(3, "WEBDL-1080p"),
    q(4, "HDTV-720p"),
    q(5, "WEBDL-720p"),
    q(6, "Bluray-720p"),
    q(7, "Bluray-1080p"),
    q(8, "WEBDL-480p"),
    q(9, "HDTV-1080p"),
    q(12, "WEBRip-480p"),
    q(UNVERIFIED_ID, "Bluray-480p"),
    q(14, "WEBRip-720p"),
    q(15, "WEBRip-1080p"),
    q(16, "HDTV-2160p"),
    q(17, "WEBRip-2160p"),
    q(18, "WEBDL-2160p"),
    q(19, "Bluray-2160p"),
    q(30, "Remux-1080p"),
    q(31, "Remux-2160p"),
    q(UNVERIFIED_ID, "Bluray-576p"),
];

/// The built-in table for one arr.
pub fn table(app: App) -> &'static [Quality] {
    match app {
        App::Sonarr => SONARR_TABLE,
        App::Radarr => RADARR_TABLE,
    }
}

/// Sonarr's table (kept for callers that predate [`App`]).
pub fn quality_by_id(id: i64) -> Option<Quality> {
    quality_by_id_for(App::Sonarr, id)
}

pub fn quality_by_id_for(app: App, id: i64) -> Option<Quality> {
    if id == UNVERIFIED_ID {
        return None;
    }
    table(app).iter().copied().find(|q| q.id == id)
}

/// The one name this crate uses for a quality whatever the arr calls it, which
/// is Sonarr's name. `Remux-1080p` (Radarr) and `Bluray-1080p Remux` (Sonarr)
/// are the same key. `None` for a quality the parser never produces
/// (Raw-HD, BR-DISK, CAM, ...).
pub(crate) fn canonical_key(name: &str) -> Option<&'static str> {
    let n = name.trim();
    let alias = match n.to_ascii_lowercase().as_str() {
        "remux-1080p" => Some("Bluray-1080p Remux"),
        "remux-2160p" => Some("Bluray-2160p Remux"),
        _ => None,
    };
    alias.or_else(|| {
        SONARR_TABLE
            .iter()
            .map(|q| q.name)
            .find(|k| k.eq_ignore_ascii_case(n))
    })
}

/// The built-in entry of `app` for a canonical key.
pub(crate) fn table_entry(app: App, key: &str) -> Option<Quality> {
    table(app)
        .iter()
        .copied()
        .find(|q| canonical_key(q.name) == Some(key))
}

/// Map a parsed source and resolution onto an arr quality, the way Sonarr
/// does. A missing resolution follows Sonarr's defaults: HDTV is SDTV, every
/// other source is 480p. Returns `None` for a combination the arrs have no
/// quality for (for example HDTV-576p or DVD at 1080p).
pub fn quality_for(source: Source, res: Option<Resolution>, remux: bool) -> Option<Quality> {
    quality_for_app(App::Sonarr, source, res, remux)
}

/// [`quality_for`] with the id and name of the given arr.
pub fn quality_for_app(
    app: App,
    source: Source,
    res: Option<Resolution>,
    remux: bool,
) -> Option<Quality> {
    canonical_name(source, res, remux).and_then(|k| table_entry(app, k))
}

/// The canonical (Sonarr) name for a source and resolution.
pub(crate) fn canonical_name(
    source: Source,
    res: Option<Resolution>,
    remux: bool,
) -> Option<&'static str> {
    use Resolution::*;
    if remux && source == Source::Bluray {
        match res {
            Some(R1080) => return Some("Bluray-1080p Remux"),
            Some(R2160) => return Some("Bluray-2160p Remux"),
            _ => {}
        }
    }
    let name = match (source, res) {
        (Source::Hdtv, None | Some(R480 | R576)) => "SDTV",
        (Source::Hdtv, Some(R720)) => "HDTV-720p",
        (Source::Hdtv, Some(R1080)) => "HDTV-1080p",
        (Source::Hdtv, Some(R2160)) => "HDTV-2160p",
        (Source::WebDl, None | Some(R480 | R576)) => "WEBDL-480p",
        (Source::WebDl, Some(R720)) => "WEBDL-720p",
        (Source::WebDl, Some(R1080)) => "WEBDL-1080p",
        (Source::WebDl, Some(R2160)) => "WEBDL-2160p",
        (Source::WebRip, None | Some(R480 | R576)) => "WEBRip-480p",
        (Source::WebRip, Some(R720)) => "WEBRip-720p",
        (Source::WebRip, Some(R1080)) => "WEBRip-1080p",
        (Source::WebRip, Some(R2160)) => "WEBRip-2160p",
        (Source::Bluray, None | Some(R480)) => "Bluray-480p",
        (Source::Bluray, Some(R576)) => "Bluray-576p",
        (Source::Bluray, Some(R720)) => "Bluray-720p",
        (Source::Bluray, Some(R1080)) => "Bluray-1080p",
        (Source::Bluray, Some(R2160)) => "Bluray-2160p",
        (Source::Dvd, None | Some(R480 | R576)) => "DVD",
        (Source::Dvd, Some(_)) => return None,
    };
    Some(name)
}
