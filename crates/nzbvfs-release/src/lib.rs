//! Release-name parser and quality filter (WI-4581, M6).
//!
//! Pure: no I/O, no network. `nzbvfs-arr` reads the Sonarr/Radarr profile and
//! size definitions as JSON; this crate types them (`QualityProfile`,
//! `QualityDefinition`), parses release titles onto the arr quality names and
//! ids, and decides whether a search result is kept (`QualityFilter`).
//!
//! Out of scope in stage 1: custom formats and their scores. They are the main
//! compatibility gap with a TRaSH-style profile.

mod compare;
mod filter;
mod language;
mod parse;
mod profile;
mod quality;

pub use compare::sonarr_radarr_diff;
pub use filter::{
    Accepted, Candidate, FilterConfig, FilterError, QualityFilter, Rejection, RejectionReason,
    TableMismatch,
};
pub use language::{Language, LanguageRule};
pub use parse::{MediaKind, ParseFailure, ParsedRelease, Revision, parse_release};
pub use profile::{ProfileError, QualityDefinition, QualityProfile, parse_definitions};
pub use quality::{
    App, Quality, Resolution, Source, UNVERIFIED_ID, quality_by_id, quality_by_id_for, quality_for,
    quality_for_app, table,
};
