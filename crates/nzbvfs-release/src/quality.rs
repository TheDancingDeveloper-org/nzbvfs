//! Sonarr/Radarr quality names and ids (shared `/api/v3` quality table).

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

/// One arr quality: the id and name the arr uses in a profile.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct Quality {
    pub id: i64,
    pub name: &'static str,
}

const TABLE: &[Quality] = &[
    Quality {
        id: 1,
        name: "SDTV",
    },
    Quality { id: 2, name: "DVD" },
    Quality {
        id: 3,
        name: "WEBDL-1080p",
    },
    Quality {
        id: 4,
        name: "HDTV-720p",
    },
    Quality {
        id: 5,
        name: "WEBDL-720p",
    },
    Quality {
        id: 6,
        name: "Bluray-720p",
    },
    Quality {
        id: 7,
        name: "Bluray-1080p",
    },
    Quality {
        id: 8,
        name: "WEBDL-480p",
    },
    Quality {
        id: 9,
        name: "HDTV-1080p",
    },
    Quality {
        id: 12,
        name: "WEBRip-480p",
    },
    Quality {
        id: 13,
        name: "Bluray-480p",
    },
    Quality {
        id: 14,
        name: "WEBRip-720p",
    },
    Quality {
        id: 15,
        name: "WEBRip-1080p",
    },
    Quality {
        id: 16,
        name: "HDTV-2160p",
    },
    Quality {
        id: 17,
        name: "WEBRip-2160p",
    },
    Quality {
        id: 18,
        name: "WEBDL-2160p",
    },
    Quality {
        id: 19,
        name: "Bluray-2160p",
    },
    Quality {
        id: 20,
        name: "Bluray-1080p Remux",
    },
    Quality {
        id: 21,
        name: "Bluray-2160p Remux",
    },
    Quality {
        id: 22,
        name: "Bluray-576p",
    },
];

pub fn quality_by_id(id: i64) -> Option<Quality> {
    TABLE.iter().copied().find(|q| q.id == id)
}

fn named(name: &str) -> Option<Quality> {
    TABLE.iter().copied().find(|q| q.name == name)
}

/// Map a parsed source and resolution onto an arr quality, the way Sonarr
/// does. A missing resolution follows Sonarr's defaults: HDTV is SDTV, every
/// other source is 480p. Returns `None` for a combination the arrs have no
/// quality for (for example HDTV-576p or DVD at 1080p).
pub fn quality_for(source: Source, res: Option<Resolution>, remux: bool) -> Option<Quality> {
    use Resolution::*;
    if remux && source == Source::Bluray {
        match res {
            Some(R1080) => return named("Bluray-1080p Remux"),
            Some(R2160) => return named("Bluray-2160p Remux"),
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
    named(name)
}
