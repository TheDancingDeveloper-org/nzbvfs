//! The quality filter: does a search result fit the arr's quality profile?

use crate::language::{Language, LanguageRule};
use crate::parse::{ParseFailure, ParsedRelease, parse_release};
use crate::profile::{QualityDefinition, QualityProfile};
use crate::quality::{App, canonical_key, quality_by_id_for, table_entry};
use std::collections::HashMap;
use std::fmt;

/// What the caller configures. `min_quality` / `max_quality` are arr quality
/// ids; when absent they are the profile's lowest and highest allowed.
#[derive(Debug, Clone, Default)]
pub struct FilterConfig {
    pub min_quality: Option<i64>,
    pub max_quality: Option<i64>,
    /// `None` falls back to the profile's language, then to any.
    pub languages: Option<LanguageRule>,
    /// Which arr the profile came from. `None` detects it from the profile's
    /// own ids and names. It only decides which built-in table the profile is
    /// checked against for [`TableMismatch`] notes and for entries that carry
    /// no name; matching itself uses the arr's ids and names.
    pub app: Option<App>,
}

/// The arr's quality id or name disagrees with this crate's built-in table.
/// The arr is trusted: the quality is matched by the name the profile carries
/// and this note says the table is out of step. Not an error.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TableMismatch {
    pub app: App,
    pub arr_id: i64,
    pub arr_name: String,
    /// The built-in table's name for `arr_id`, if it has one.
    pub table_name: Option<&'static str>,
    /// The built-in table's id for this quality, if it has a verified one.
    pub table_id: Option<i64>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum FilterError {
    NoAllowedQuality,
    UnknownQuality(i64),
    MinAboveMax,
}

impl fmt::Display for FilterError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::NoAllowedQuality => f.write_str("profile allows no quality"),
            Self::UnknownQuality(id) => write!(f, "quality id {id} is not in the profile"),
            Self::MinAboveMax => f.write_str("minimum quality is above the maximum"),
        }
    }
}

impl std::error::Error for FilterError {}

/// A search result to judge. For a season pack, `runtime_minutes` is the
/// combined runtime of the pack.
#[derive(Debug, Clone)]
pub struct Candidate<'a> {
    pub title: &'a str,
    pub size_bytes: Option<u64>,
    pub runtime_minutes: Option<f64>,
}

#[derive(Debug, Clone, PartialEq)]
pub enum RejectionReason {
    Unparsed(ParseFailure),
    QualityUnknown,
    QualityNotInProfile(String),
    QualityNotAllowed(String),
    BelowMinimumQuality(String),
    AboveMaximumQuality(String),
    /// A size limit applies but the size or runtime is missing.
    SizeUnchecked,
    TooSmall {
        mb_per_min: f64,
        min: f64,
    },
    TooLarge {
        mb_per_min: f64,
        max: f64,
    },
    Language,
}

#[derive(Debug, Clone, PartialEq)]
pub struct Rejection {
    pub reason: RejectionReason,
    /// Present when the title parsed.
    pub parsed: Option<Box<ParsedRelease>>,
}

impl fmt::Display for Rejection {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match &self.reason {
            RejectionReason::Unparsed(p) => write!(f, "unparsed: {p}"),
            RejectionReason::QualityUnknown => f.write_str("quality could not be determined"),
            RejectionReason::QualityNotInProfile(q) => write!(f, "{q} is not in the profile"),
            RejectionReason::QualityNotAllowed(q) => write!(f, "{q} is not allowed by the profile"),
            RejectionReason::BelowMinimumQuality(q) => {
                write!(f, "{q} is below the minimum quality")
            }
            RejectionReason::AboveMaximumQuality(q) => {
                write!(f, "{q} is above the maximum quality")
            }
            RejectionReason::SizeUnchecked => {
                f.write_str("size limit set but size or runtime unknown")
            }
            RejectionReason::TooSmall { mb_per_min, min } => {
                write!(
                    f,
                    "{mb_per_min:.1} MB/min is below the {min:.1} MB/min minimum"
                )
            }
            RejectionReason::TooLarge { mb_per_min, max } => {
                write!(
                    f,
                    "{mb_per_min:.1} MB/min is above the {max:.1} MB/min maximum"
                )
            }
            RejectionReason::Language => f.write_str("language not accepted"),
        }
    }
}

impl std::error::Error for Rejection {}

pub type Accepted = ParsedRelease;

pub struct QualityFilter {
    profile: QualityProfile,
    definitions: Vec<QualityDefinition>,
    /// Canonical quality name to index in `profile.qualities`.
    by_key: HashMap<&'static str, usize>,
    mismatches: Vec<TableMismatch>,
    min_pos: usize,
    max_pos: usize,
    languages: LanguageRule,
}

impl QualityFilter {
    pub fn new(
        profile: QualityProfile,
        definitions: Vec<QualityDefinition>,
        config: &FilterConfig,
    ) -> Result<Self, FilterError> {
        let (lo, hi) = profile
            .allowed_range()
            .ok_or(FilterError::NoAllowedQuality)?;
        let pos = |id: i64| {
            profile
                .position_of(id)
                .ok_or(FilterError::UnknownQuality(id))
        };
        let min_pos = config.min_quality.map(pos).transpose()?.unwrap_or(lo);
        let max_pos = config.max_quality.map(pos).transpose()?.unwrap_or(hi);
        if min_pos > max_pos {
            return Err(FilterError::MinAboveMax);
        }
        let languages = config.languages.clone().unwrap_or_else(|| {
            profile
                .language
                .map(|l: Language| LanguageRule::only(vec![l], true))
                .unwrap_or_default()
        });
        let app = config.app.unwrap_or_else(|| detect_app(&profile));
        let (by_key, mismatches) = index_profile(&profile, app);
        Ok(Self {
            profile,
            definitions,
            by_key,
            mismatches,
            min_pos,
            max_pos,
            languages,
        })
    }

    /// Where the arr's qualities disagree with the built-in table.
    pub fn table_mismatches(&self) -> &[TableMismatch] {
        &self.mismatches
    }

    pub fn evaluate(&self, c: &Candidate<'_>) -> Result<Accepted, Rejection> {
        let parsed = parse_release(c.title).map_err(|e| Rejection {
            reason: RejectionReason::Unparsed(e),
            parsed: None,
        })?;
        let reject = |reason| {
            Err(Rejection {
                reason,
                parsed: Some(Box::new(parsed.clone())),
            })
        };
        let Some(q) = parsed.quality else {
            return reject(RejectionReason::QualityUnknown);
        };
        // Match on the profile's own entry for this quality, found by name
        // (and by id where the entry has no name), not by a built-in id.
        let Some(&idx) = self.by_key.get(q.name) else {
            return reject(RejectionReason::QualityNotInProfile(q.name.to_string()));
        };
        let entry = &self.profile.qualities[idx];
        let name = entry.name.clone();
        let pos = entry.position;
        if !entry.allowed {
            return reject(RejectionReason::QualityNotAllowed(name));
        }
        if pos < self.min_pos {
            return reject(RejectionReason::BelowMinimumQuality(name));
        }
        if pos > self.max_pos {
            return reject(RejectionReason::AboveMaximumQuality(name));
        }
        if let Some(def) = self
            .definitions
            .iter()
            .find(|d| d.quality_id == entry.quality_id)
        {
            let limited = def.min_mb_per_min > 0.0 || def.max_mb_per_min.is_some();
            if limited {
                let (Some(bytes), Some(mins)) = (c.size_bytes, c.runtime_minutes) else {
                    return reject(RejectionReason::SizeUnchecked);
                };
                if mins <= 0.0 {
                    return reject(RejectionReason::SizeUnchecked);
                }
                let mb_per_min = bytes as f64 / (1024.0 * 1024.0) / mins;
                if mb_per_min < def.min_mb_per_min {
                    return reject(RejectionReason::TooSmall {
                        mb_per_min,
                        min: def.min_mb_per_min,
                    });
                }
                if let Some(max) = def.max_mb_per_min
                    && mb_per_min > max
                {
                    return reject(RejectionReason::TooLarge { mb_per_min, max });
                }
            }
        }
        if !self.languages.accepts(&parsed.languages) {
            return reject(RejectionReason::Language);
        }
        Ok(parsed)
    }
}

/// Sonarr or Radarr, by whichever built-in table the profile's `(id, name)`
/// pairs match more of. A tie is Sonarr.
fn detect_app(profile: &QualityProfile) -> App {
    let hits = |app: App| {
        profile
            .qualities
            .iter()
            .filter(|p| quality_by_id_for(app, p.quality_id).is_some_and(|q| q.name == p.name))
            .count()
    };
    if hits(App::Radarr) > hits(App::Sonarr) {
        App::Radarr
    } else {
        App::Sonarr
    }
}

fn index_profile(
    profile: &QualityProfile,
    app: App,
) -> (HashMap<&'static str, usize>, Vec<TableMismatch>) {
    let mut by_key = HashMap::new();
    let mut notes = Vec::new();
    for (i, p) in profile.qualities.iter().enumerate() {
        // The arr's name wins. A name this crate never produces (Raw-HD,
        // BR-DISK, CAM) matches nothing: falling back to its id would risk
        // reading it as a different quality. An entry with no name at all is
        // read by id, from the built-in table.
        let key = if p.name.trim().is_empty() {
            quality_by_id_for(app, p.quality_id).and_then(|q| canonical_key(q.name))
        } else {
            canonical_key(&p.name)
        };
        let Some(key) = key else { continue };
        by_key.entry(key).or_insert(i);
        if p.name.trim().is_empty() {
            continue;
        }
        let by_id = quality_by_id_for(app, p.quality_id);
        let table_id = table_entry(app, key).map(|q| q.id);
        if by_id.map(|q| q.name) != Some(p.name.as_str()) || table_id != Some(p.quality_id) {
            // The table has no verified id for this quality at all: not a
            // disagreement, just a gap the name already covers.
            if table_id == Some(crate::quality::UNVERIFIED_ID) && by_id.is_none() {
                continue;
            }
            notes.push(TableMismatch {
                app,
                arr_id: p.quality_id,
                arr_name: p.name.clone(),
                table_name: by_id.map(|q| q.name),
                table_id: table_id.filter(|id| *id != crate::quality::UNVERIFIED_ID),
            });
        }
    }
    (by_key, notes)
}
