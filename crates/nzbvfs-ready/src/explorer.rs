//! nzb-explorer as a ready source (WI-5693): `GET /api/v1/ready?since=` is a
//! change feed of healthy releases plus the ids that left `healthy`.
//!
//! [`HttpExplorerApi`] adapts that feed to the [`ReadyApi`] seam, so
//! [`ReadySync`](crate::ReadySync) (opening, the exact-size publish, retries,
//! the stored sequence) is shared with the nzbvault source:
//!
//! - `changes(seq)` polls `/ready?since=<seq>_&limit=`: every item is a
//!   `bind` of slot `<id>`, every `removed` id an `unbind`. `seq` is the
//!   feed cursor's microseconds (its `<micros>_<id>` form); `0` means "from
//!   the start" (no `since`, which is also a full snapshot).
//! - `list` is empty with sequence `0`: the first pass clears bindings left by
//!   another source, and the feed then supplies everything through
//!   `changes(0)`.
//! - `fetch_nzb` is `GET <nzb_url>` (`/api/v1/nzb/{id}`). A release's id is the
//!   SHA-256 of its NZB, so the id is the `nzb_sha256` the syncer verifies.
//! - `feedback` is `POST /api/v1/ready/feedback` with a bearer token.
//!
//! Feed and NZB requests carry the key only in `X-Api-Key`; feedback carries it
//! as a bearer token. It never appears in an error message.
//! nzb-explorer's items carry a release name and a newznab category, not a
//! slot: [`to_ready_item`] reads the title and year (movies, 2xxx) or show
//! and `SxxEyy` (TV, 5xxx) from the name.

use std::sync::Mutex;
use std::time::Duration;

use serde::{Deserialize, Serialize};

use crate::api::{
    ApiError, ChangesOutcome, ChangesPage, Feedback, ListOutcome, ReadyApi, ReadyChange, ReadyItem,
    ReadyPage,
};
use crate::client::{MAX_NZB_BYTES, PREFIX, encode, read_json, status_error, transport_error};

/// The most items nzb-explorer returns for one request.
const MAX_LIMIT: usize = 1000;

/// A JSON `null` reads as the type's default, like a missing key: the feed
/// writes `null` for empty values (`"episodes": null` on every item).
/// `Option` fields need no help; this is for the plain ones.
fn null_as_default<'de, D, T>(deserializer: D) -> Result<T, D::Error>
where
    D: serde::Deserializer<'de>,
    T: Default + Deserialize<'de>,
{
    Ok(Option::<T>::deserialize(deserializer)?.unwrap_or_default())
}

/// One release of the feed (nzb-explorer `ready.rs`).
#[derive(Clone, Debug, Default, Deserialize)]
pub struct ExplorerItem {
    pub id: String,
    #[serde(default, deserialize_with = "null_as_default")]
    pub title: String,
    /// Newznab category: 2xxx movies, 5xxx TV.
    #[serde(default, deserialize_with = "null_as_default")]
    pub category: i64,
    #[serde(default, deserialize_with = "null_as_default")]
    pub size_bytes: i64,
    #[serde(default)]
    pub tmdb_id: Option<i64>,
    #[serde(default)]
    pub imdb_id: Option<i64>,
    #[serde(default, deserialize_with = "null_as_default")]
    pub health_state: String,
    #[serde(default)]
    pub last_checked_at: Option<String>,
    #[serde(default, deserialize_with = "null_as_default")]
    pub updated_at: String,
    #[serde(default, deserialize_with = "null_as_default")]
    pub nzb_url: String,
    /// The identified release's real name (the posted `title` may be obfuscated).
    #[serde(default)]
    pub name: Option<String>,
    /// `movie` or `tv`, from the feed's identification.
    #[serde(default)]
    pub media_type: Option<String>,
    #[serde(default)]
    pub canonical_title: Option<String>,
    #[serde(default)]
    pub year: Option<i64>,
    #[serde(default)]
    pub season: Option<i64>,
    #[serde(default)]
    pub episode: Option<i64>,
    #[serde(default, deserialize_with = "null_as_default")]
    pub episodes: Vec<i64>,
    #[serde(default)]
    pub tvdb_id: Option<i64>,
    #[serde(default)]
    pub identity_grade: Option<String>,
}

/// One `GET /ready` response.
#[derive(Clone, Debug, Default, Deserialize)]
pub struct ExplorerPage {
    #[serde(default, deserialize_with = "null_as_default")]
    pub items: Vec<ExplorerItem>,
    #[serde(default, deserialize_with = "null_as_default")]
    pub removed: Vec<String>,
    #[serde(default)]
    pub next_cursor: Option<String>,
    #[serde(default, deserialize_with = "null_as_default")]
    pub has_more: bool,
}

/// nzb-explorer over HTTP, as a [`ReadyApi`].
pub struct HttpExplorerApi {
    base: String,
    key: String,
    feedback_key: String,
    agent: ureq::Agent,
    /// The last full cursor returned, so a page boundary inside one
    /// microsecond resumes after the right id. A restart resumes from the
    /// stored microseconds alone, which only repeats items (harmless).
    last: Mutex<Option<(i64, String)>>,
}

impl std::fmt::Debug for HttpExplorerApi {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("HttpExplorerApi")
            .field("base", &self.base)
            .finish_non_exhaustive()
    }
}

impl HttpExplorerApi {
    /// `base` is nzb-explorer's URL; a trailing `/api/v1` is accepted.
    pub fn new(base: &str, key: String, timeout: Duration) -> Self {
        Self::with_feedback_key(base, key.clone(), key, timeout)
    }

    /// Construct the client with a separate bearer token for feedback.
    pub fn with_feedback_key(
        base: &str,
        key: String,
        feedback_key: String,
        timeout: Duration,
    ) -> Self {
        let base = base.trim().trim_end_matches('/');
        let base = base.strip_suffix(PREFIX).unwrap_or(base).to_string();
        let agent = ureq::Agent::config_builder()
            .http_status_as_error(false)
            .timeout_global(Some(timeout))
            .build()
            .into();
        HttpExplorerApi {
            base,
            key,
            feedback_key,
            agent,
            last: Mutex::new(None),
        }
    }

    fn get(&self, url: &str, accept: &str) -> Result<ureq::http::Response<ureq::Body>, ApiError> {
        self.agent
            .get(url)
            .header("Accept", accept)
            .header("X-Api-Key", &self.key)
            .header("User-Agent", "nzbvfs-ready/0.1")
            .call()
            .map_err(|error| transport_error(url, &error))
    }

    fn since_param(&self, micros: i64) -> Option<String> {
        if micros <= 0 {
            return None;
        }
        let last = self.last.lock().unwrap_or_else(|e| e.into_inner());
        Some(match last.as_ref() {
            Some((m, id)) if *m == micros => format!("{m}_{id}"),
            _ => format!("{micros}_"),
        })
    }

    /// One `/ready` request after `micros` (`0` = from the start).
    pub fn feed(&self, micros: i64, limit: usize) -> Result<ExplorerPage, ApiError> {
        let mut url = format!(
            "{}{PREFIX}/ready?limit={}",
            self.base,
            limit.clamp(1, MAX_LIMIT)
        );
        if let Some(since) = self.since_param(micros) {
            url.push_str(&format!("&since={}", encode(&since)));
        }
        let response = self.get(&url, "application/json")?;
        let status = response.status().as_u16();
        if status != 200 {
            return Err(status_error(&url, status));
        }
        let page: ExplorerPage = read_json(&url, response)?;
        if let Some((m, id)) = page.next_cursor.as_deref().and_then(parse_cursor) {
            *self.last.lock().unwrap_or_else(|e| e.into_inner()) = Some((m, id));
        }
        Ok(page)
    }
}

/// `<micros>_<id>` as `(micros, id)`.
fn parse_cursor(cursor: &str) -> Option<(i64, String)> {
    let (micros, id) = cursor.split_once('_')?;
    Some((micros.parse().ok()?, id.to_string()))
}

impl ReadyApi for HttpExplorerApi {
    fn list(
        &self,
        _cursor: &str,
        _limit: usize,
        _etag: Option<&str>,
    ) -> Result<ListOutcome, ApiError> {
        Ok(ListOutcome::Page {
            page: ReadyPage::default(),
            etag: None,
            seq: 0,
        })
    }

    fn changes(&self, since: i64, limit: usize) -> Result<ChangesOutcome, ApiError> {
        let page = self.feed(since, limit)?;
        let next_seq = page
            .next_cursor
            .as_deref()
            .and_then(parse_cursor)
            .map_or(since, |(micros, _)| micros.max(since));
        let mut changes = Vec::with_capacity(page.removed.len() + page.items.len());
        // Removals first: an id that is both removed and listed (deleted, then
        // posted again) ends up bound.
        for id in &page.removed {
            changes.push(ReadyChange {
                seq: next_seq,
                action: "unbind".into(),
                slot: id.clone(),
                reason: "left healthy".into(),
                binding_rev: 0,
                item: None,
            });
        }
        for item in &page.items {
            match to_ready_item(item) {
                Ok(ready) => changes.push(ReadyChange {
                    seq: next_seq,
                    action: "bind".into(),
                    slot: ready.slot.clone(),
                    reason: String::new(),
                    binding_rev: ready.binding_rev,
                    item: Some(ready),
                }),
                Err(reason) => {
                    log::warn!("nzbvfs-ready: explorer release {}: {reason}", item.id);
                    // Not placeable: make sure no stale binding stays.
                    changes.push(ReadyChange {
                        seq: next_seq,
                        action: "unbind".into(),
                        slot: item.id.clone(),
                        reason,
                        binding_rev: 0,
                        item: None,
                    });
                }
            }
        }
        Ok(ChangesOutcome::Changes(ChangesPage {
            changes,
            next_seq,
            has_more: page.has_more,
        }))
    }

    fn fetch_nzb(&self, release_id: &str, _sha256: &str) -> Result<Vec<u8>, ApiError> {
        let url = format!("{}{PREFIX}/nzb/{}", self.base, encode(release_id));
        let response = self.get(&url, "application/x-nzb")?;
        let status = response.status().as_u16();
        if status != 200 {
            return Err(status_error(&url, status));
        }
        response
            .into_body()
            .with_config()
            .limit(MAX_NZB_BYTES)
            .read_to_vec()
            .map_err(|error| ApiError::transient(format!("{url}: reading the NZB: {error}")))
    }

    fn feedback(&self, feedback: &Feedback) -> Result<(), ApiError> {
        #[derive(Serialize)]
        struct ExplorerFeedback<'a> {
            id: &'a str,
            reason: &'a str,
            detail: &'a str,
            offset: i64,
        }
        let id = if feedback.release_id.trim().is_empty() {
            feedback.nzb_sha256.as_str()
        } else {
            feedback.release_id.as_str()
        };
        let body = serde_json::to_vec(&ExplorerFeedback {
            id,
            reason: &feedback.reason,
            detail: &feedback.detail,
            offset: feedback.offset,
        })
        .map_err(|error| ApiError::fatal(format!("explorer feedback JSON: {error}")))?;
        let url = format!("{}{PREFIX}/ready/feedback", self.base);
        let response = self
            .agent
            .post(&url)
            .header("Content-Type", "application/json")
            .header("Authorization", &format!("Bearer {}", self.feedback_key))
            .header("User-Agent", "nzbvfs-ready/0.1")
            .send(&body[..])
            .map_err(|error| transport_error(&url, &error))?;
        match response.status().as_u16() {
            200..=299 => Ok(()),
            status => Err(status_error(&url, status)),
        }
    }
}

/// A feed release as a slot: `slot` and `release_id` are the id, which is also
/// the NZB's SHA-256. `Err` says why the name or category cannot be placed.
pub fn to_ready_item(item: &ExplorerItem) -> Result<ReadyItem, String> {
    let id = item.id.trim().to_ascii_lowercase();
    if id.len() != 64 || !id.bytes().all(|b| b.is_ascii_hexdigit()) {
        return Err(format!("id {:?} is not a SHA-256", item.id));
    }
    if !item.health_state.is_empty() && item.health_state != "healthy" {
        return Err(format!("health_state {:?}", item.health_state));
    }
    let mut ready = ReadyItem {
        slot: id.clone(),
        release_id: id.clone(),
        nzb_sha256: id,
        tmdb_id: item.tmdb_id.unwrap_or(0),
        tvdb_id: item.tvdb_id.filter(|n| *n > 0).unwrap_or(0),
        imdb_id: item
            .imdb_id
            .filter(|n| *n > 0)
            .map_or_else(String::new, |n| format!("tt{n:07}")),
        container: "mkv".into(),
        slot_since: rfc3339_secs(&item.updated_at).unwrap_or(0),
        binding_rev: binding_rev(item),
        ..ReadyItem::default()
    };
    // The identified name, else the posted title.
    let named = item
        .name
        .as_deref()
        .map(str::trim)
        .filter(|n| !n.is_empty());
    let source = named.unwrap_or(&item.title);
    ready.release_name = source.trim().to_string();
    ready.posted_name = item.title.trim().to_string();
    ready.release_size = item.size_bytes.max(0);
    let canonical = item
        .canonical_title
        .as_deref()
        .map(str::trim)
        .filter(|t| !t.is_empty());
    let feed_type = match item
        .media_type
        .as_deref()
        .map(|t| t.trim().to_ascii_lowercase())
        .as_deref()
    {
        Some("movie") => Some("movie"),
        Some("tv") => Some("tv"),
        _ => None,
    };
    let kind = match (feed_type, item.category / 1000) {
        (Some(kind), _) => kind,
        (None, 2) => "movie",
        (None, 5) => "tv",
        _ => return Err(format!("category {} is not movies or TV", item.category)),
    };
    if kind == "movie" {
        let (parsed, parsed_year) = movie_name(source);
        ready.media_type = "movie".into();
        ready.title = canonical.map_or(parsed, str::to_string);
        ready.year = item.year.filter(|y| *y > 0).unwrap_or(parsed_year);
    } else {
        let parsed = episode_name(source).or_else(|| episode_name(&item.title));
        let feed_se = match (item.season, item.episode) {
            (Some(s), Some(e)) if e > 0 => Some((s, e)),
            (Some(s), None) => item.episodes.first().filter(|e| **e > 0).map(|e| (s, *e)),
            _ => None,
        };
        let (show, season, episode) = match (parsed, feed_se, canonical) {
            (Some((show, s, e)), feed, canonical) => {
                let (s, e) = feed.unwrap_or((s, e));
                (canonical.map_or(show, str::to_string), s, e)
            }
            (None, Some((s, e)), Some(title)) => (title.to_string(), s, e),
            (None, Some((s, e)), None) => (words(source).join(" "), s, e),
            (None, None, _) => return Err(format!("no SxxEyy in {source:?}")),
        };
        ready.media_type = "tv".into();
        ready.title = show;
        ready.season = season;
        ready.episode = episode;
    }
    if ready.title.trim().is_empty() {
        return Err(format!("no title in {source:?}"));
    }
    Ok(ready)
}

/// A rev that changes when the name, category or ids do, so a re-identified
/// release rebinds and a re-verified one does not (FNV-1a, kept positive).
fn binding_rev(item: &ExplorerItem) -> i64 {
    let mut hash: u64 = 0xcbf2_9ce4_8422_2325;
    let mut feed = |bytes: &[u8]| {
        for byte in bytes.iter().chain(&[0u8]) {
            hash ^= u64::from(*byte);
            hash = hash.wrapping_mul(0x0100_0000_01b3);
        }
    };
    feed(item.title.as_bytes());
    feed(item.name.as_deref().unwrap_or("").as_bytes());
    feed(item.media_type.as_deref().unwrap_or("").as_bytes());
    feed(item.canonical_title.as_deref().unwrap_or("").as_bytes());
    feed(&item.year.unwrap_or(0).to_le_bytes());
    feed(&item.season.unwrap_or(-1).to_le_bytes());
    feed(&item.episode.unwrap_or(-1).to_le_bytes());
    for episode in &item.episodes {
        feed(&episode.to_le_bytes());
    }
    feed(&item.tvdb_id.unwrap_or(0).to_le_bytes());
    feed(&item.category.to_le_bytes());
    feed(&item.tmdb_id.unwrap_or(0).to_le_bytes());
    feed(&item.imdb_id.unwrap_or(0).to_le_bytes());
    (hash >> 1) as i64
}

/// `2026-12-17T10:00:00.123456Z` as Unix seconds. `None` for anything else.
fn rfc3339_secs(value: &str) -> Option<i64> {
    let value = value.trim().strip_suffix('Z')?;
    let (date, time) = value.split_once('T')?;
    let mut d = date.split('-').map(|p| p.parse::<i64>().ok());
    let (y, m, day) = (d.next()??, d.next()??, d.next()??);
    let time = time.split('.').next()?;
    let mut t = time.split(':').map(|p| p.parse::<i64>().ok());
    let (h, mi, s) = (t.next()??, t.next()??, t.next()??);
    if !(1..=12).contains(&m) || !(1..=31).contains(&day) {
        return None;
    }
    // Days from civil (Howard Hinnant).
    let y = if m <= 2 { y - 1 } else { y };
    let era = y.div_euclid(400);
    let yoe = y - era * 400;
    let doy = (153 * (m + if m > 2 { -3 } else { 9 }) + 2) / 5 + day - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    let days = era * 146_097 + doe - 719_468;
    Some(days * 86_400 + h * 3600 + mi * 60 + s)
}

/// Release-name words: scene names use `.` or `_` for spaces.
fn words(name: &str) -> Vec<&str> {
    name.split(|c: char| c == '.' || c == '_' || c.is_whitespace())
        .filter(|w| !w.is_empty())
        .collect()
}

fn is_year(word: &str) -> Option<i64> {
    let word = word.trim_matches(|c| c == '(' || c == ')' || c == '[' || c == ']');
    (word.len() == 4 && word.bytes().all(|b| b.is_ascii_digit()))
        .then(|| word.parse::<i64>().ok())
        .flatten()
        .filter(|y| (1900..=2099).contains(y))
}

/// `Heat.1995.1080p.BluRay-GRP` as `("Heat", 1995)`; with no year the whole
/// name is the title and the year is `0`.
pub fn movie_name(name: &str) -> (String, i64) {
    let words = words(name);
    // The last year after the first word: "2012.2009" is the film 2012.
    let at = words
        .iter()
        .enumerate()
        .skip(1)
        .filter(|(_, w)| is_year(w).is_some())
        .map(|(i, _)| i)
        .next_back();
    match at {
        Some(i) => (words[..i].join(" "), is_year(words[i]).unwrap_or(0)),
        None => (words.join(" "), 0),
    }
}

/// `Show.Name.S02E07.720p` as `("Show Name", 2, 7)`.
pub fn episode_name(name: &str) -> Option<(String, i64, i64)> {
    let words = words(name);
    for (i, word) in words.iter().enumerate().skip(1) {
        let lower = word.to_ascii_lowercase();
        let Some(rest) = lower.strip_prefix('s') else {
            continue;
        };
        let Some((season, rest)) = rest.split_once('e') else {
            continue;
        };
        let num: String = rest.chars().take_while(char::is_ascii_digit).collect();
        if season.is_empty() || !season.bytes().all(|b| b.is_ascii_digit()) || num.is_empty() {
            continue;
        }
        let (season, episode) = (season.parse().ok()?, num.parse().ok()?);
        if episode > 0 {
            return Some((words[..i].join(" "), season, episode));
        }
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;

    fn item(title: &str, category: i64) -> ExplorerItem {
        ExplorerItem {
            id: "a".repeat(64),
            title: title.into(),
            category,
            tmdb_id: Some(949),
            imdb_id: Some(113277),
            health_state: "healthy".into(),
            updated_at: "2026-12-17T10:00:00.500000Z".into(),
            ..ExplorerItem::default()
        }
    }

    #[test]
    fn movie_names_split_title_and_year() {
        assert_eq!(
            movie_name("Heat.1995.1080p.BluRay-GRP"),
            ("Heat".into(), 1995)
        );
        assert_eq!(movie_name("2012.2009.720p"), ("2012".into(), 2009));
        assert_eq!(
            movie_name("The Matrix (1999) 1080p"),
            ("The Matrix".into(), 1999)
        );
        assert_eq!(movie_name("No Year Here"), ("No Year Here".into(), 0));
    }

    #[test]
    fn episode_names_split_show_season_episode() {
        assert_eq!(
            episode_name("The.Office.US.S02E07.720p.WEB"),
            Some(("The Office US".into(), 2, 7))
        );
        assert_eq!(
            episode_name("show_name_s10e100"),
            Some(("show name".into(), 10, 100))
        );
        assert_eq!(episode_name("Show.S01.COMPLETE"), None);
        assert_eq!(episode_name("S01E01.only"), None);
    }

    #[test]
    fn items_become_slots_keyed_by_their_id() {
        let movie = to_ready_item(&item("Heat.1995.1080p", 2040)).unwrap();
        assert_eq!(movie.slot, "a".repeat(64));
        assert_eq!(movie.nzb_sha256, movie.slot);
        assert_eq!(
            (movie.media_type.as_str(), movie.title.as_str(), movie.year),
            ("movie", "Heat", 1995)
        );
        assert_eq!((movie.tmdb_id, movie.imdb_id.as_str()), (949, "tt0113277"));
        assert_eq!(movie.slot_since, 1_797_501_600);
        let tv = to_ready_item(&item("Show.S03E04.720p", 5040)).unwrap();
        assert_eq!(
            (tv.media_type.as_str(), tv.season, tv.episode),
            ("tv", 3, 4)
        );
        assert!(to_ready_item(&item("Album", 3010)).is_err());
        assert!(to_ready_item(&item("Show.S03.COMPLETE", 5040)).is_err());
        let mut bad = item("Heat.1995", 2000);
        bad.id = "xyz".into();
        assert!(to_ready_item(&bad).is_err());
        bad = item("Heat.1995", 2000);
        bad.health_state = "degraded".into();
        assert!(to_ready_item(&bad).is_err());
    }

    #[test]
    fn the_rev_follows_identity_not_verification() {
        let a = item("Heat.1995", 2000);
        let mut b = a.clone();
        b.last_checked_at = Some("2026-12-18T00:00:00.000000Z".into());
        b.updated_at = "2026-12-18T00:00:00.000000Z".into();
        assert_eq!(binding_rev(&a), binding_rev(&b));
        b.tmdb_id = Some(1);
        assert_ne!(binding_rev(&a), binding_rev(&b));
        assert!(binding_rev(&a) >= 0);
    }

    const BOURNE: &str = "The.Bourne.Identity.2002.1080p.BluRay.x264-GRP";
    const OBF: &str = "lLgfL8mxWj1q0i96nwW09c";

    #[test]
    fn an_obfuscated_movie_is_placed_by_the_feed_name() {
        let mut it = item(OBF, 2040);
        it.imdb_id = Some(258463);
        it.name = Some(BOURNE.into());
        it.media_type = Some("movie".into());
        let ready = to_ready_item(&it).unwrap();
        assert_eq!(
            (ready.title.as_str(), ready.year),
            ("The Bourne Identity", 2002)
        );
        assert_eq!(ready.imdb_id, "tt0258463");
        assert!(crate::paths::slot_path(&ready, "mkv", false).is_ok());
        // Canonical title and year win over the parsed name.
        it.canonical_title = Some("The Bourne Identity".into());
        it.year = Some(2002);
        it.name = None;
        let ready = to_ready_item(&it).unwrap();
        assert_eq!(
            (ready.title.as_str(), ready.year),
            ("The Bourne Identity", 2002)
        );
        // An obfuscated title with nothing better still has no path.
        let bare = to_ready_item(&item(OBF, 2040)).unwrap();
        assert!(crate::paths::slot_path(&bare, "mkv", false).is_err());
    }

    #[test]
    fn an_obfuscated_tv_item_uses_the_feed_season_and_episode() {
        let mut it = item(OBF, 5040);
        it.media_type = Some("tv".into());
        it.canonical_title = Some("Some Show".into());
        it.season = Some(1);
        it.episode = Some(2);
        let ready = to_ready_item(&it).unwrap();
        assert_eq!(
            (
                ready.media_type.as_str(),
                ready.title.as_str(),
                ready.season,
                ready.episode
            ),
            ("tv", "Some Show", 1, 2)
        );
        // Without feed ids it still parses the name.
        let mut named = item(OBF, 5040);
        named.name = Some("Other.Show.S03E04.720p".into());
        let ready = to_ready_item(&named).unwrap();
        assert_eq!(
            (ready.title.as_str(), ready.season, ready.episode),
            ("Other Show", 3, 4)
        );
        // Nothing to go on is still an error.
        assert!(to_ready_item(&item(OBF, 5040)).is_err());
    }

    #[test]
    fn a_7xxx_item_with_a_media_type_binds() {
        let mut it = item(OBF, 7000);
        assert!(to_ready_item(&it).is_err());
        it.media_type = Some("movie".into());
        it.name = Some(BOURNE.into());
        let ready = to_ready_item(&it).unwrap();
        assert_eq!(
            (ready.media_type.as_str(), ready.title.as_str()),
            ("movie", "The Bourne Identity")
        );
    }

    #[test]
    fn old_payloads_parse_and_re_identification_rebinds() {
        let page: ExplorerPage =
            serde_json::from_str(r#"{"items":[{"id":"x","title":"Heat.1995","category":2000}]}"#)
                .unwrap();
        let old = &page.items[0];
        assert!(old.name.is_none() && old.episodes.is_empty());
        let ready = to_ready_item(&ExplorerItem {
            id: "a".repeat(64),
            ..old.clone()
        })
        .unwrap();
        assert_eq!((ready.title.as_str(), ready.year), ("Heat", 1995));
        let a = item("Heat.1995", 2000);
        let changes: Vec<fn(&mut ExplorerItem)> = vec![
            |i| i.name = Some("Heat.1995.x".into()),
            |i| i.media_type = Some("movie".into()),
            |i| i.canonical_title = Some("Heat".into()),
            |i| i.year = Some(1995),
            |i| i.season = Some(1),
            |i| i.episode = Some(1),
            |i| i.episodes = vec![1],
            |i| i.tvdb_id = Some(5),
        ];
        for change in changes {
            let mut b = a.clone();
            change(&mut b);
            assert_ne!(binding_rev(&a), binding_rev(&b));
        }
    }

    #[test]
    fn a_page_with_every_optional_field_null_parses() {
        let page: ExplorerPage = serde_json::from_str(
            r#"{"items":[{"id":"x","title":"Heat.1995","category":2000,"size_bytes":null,
                "tmdb_id":null,"imdb_id":null,"health_state":null,"last_checked_at":null,
                "updated_at":null,"nzb_url":null,"name":null,"media_type":null,
                "canonical_title":null,"year":null,"season":null,"episode":null,
                "episodes":null,"tvdb_id":null,"identity_grade":null}],
              "removed":null,"next_cursor":null,"has_more":null}"#,
        )
        .unwrap();
        let item = &page.items[0];
        assert!(item.episodes.is_empty() && item.name.is_none() && item.tvdb_id.is_none());
        assert!(item.media_type.is_none() && item.canonical_title.is_none());
        assert!(item.year.is_none() && item.season.is_none() && item.episode.is_none());
        assert!(item.identity_grade.is_none() && item.health_state.is_empty());
        assert!(page.removed.is_empty() && !page.has_more);
        let ready = to_ready_item(&ExplorerItem {
            id: "a".repeat(64),
            ..item.clone()
        })
        .unwrap();
        assert_eq!((ready.title.as_str(), ready.year), ("Heat", 1995));
    }

    #[test]
    fn cursors_parse() {
        assert_eq!(parse_cursor("12_ab"), Some((12, "ab".into())));
        assert_eq!(parse_cursor("garbage"), None);
    }
}
