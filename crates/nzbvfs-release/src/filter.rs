//! The quality filter: does a search result fit the arr's quality profile?

use crate::language::{Language, LanguageRule};
use crate::parse::{ParseFailure, ParsedRelease, parse_release};
use crate::profile::{QualityDefinition, QualityProfile};
use std::fmt;

/// What the caller configures. `min_quality` / `max_quality` are arr quality
/// ids; when absent they are the profile's lowest and highest allowed.
#[derive(Debug, Clone, Default)]
pub struct FilterConfig {
    pub min_quality: Option<i64>,
    pub max_quality: Option<i64>,
    /// `None` falls back to the profile's language, then to any.
    pub languages: Option<LanguageRule>,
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
        Ok(Self {
            profile,
            definitions,
            min_pos,
            max_pos,
            languages,
        })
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
        let name = q.name.to_string();
        let Some(pos) = self.profile.position_of(q.id) else {
            return reject(RejectionReason::QualityNotInProfile(name));
        };
        if !self.profile.is_allowed(q.id) {
            return reject(RejectionReason::QualityNotAllowed(name));
        }
        if pos < self.min_pos {
            return reject(RejectionReason::BelowMinimumQuality(name));
        }
        if pos > self.max_pos {
            return reject(RejectionReason::AboveMaximumQuality(name));
        }
        if let Some(def) = self.definitions.iter().find(|d| d.quality_id == q.id) {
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
