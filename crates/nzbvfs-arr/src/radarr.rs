//! Radarr client on `/api/v3` (WI-4542, S7).
//!
//! Radarr serves `/api/v3` like Sonarr. It reuses the Sonarr client's single
//! chokepoint, [`SonarrV3::send`], so the write gate is the same one: closed
//! by default on the disk (legacy) instance, and nothing is sent when closed.

use std::time::Duration;

use serde_json::{Value, json};

use crate::transport::UreqTransport;
use crate::version::raw_version;
use crate::{ArrError, Instance, SonarrV3, Written};

/// Radarr major versions accepted. Radarr 4 and 5 are known; 6 is accepted
/// on the assumption `/api/v3` stays (NOT verified against a live Radarr 6).
pub const RADARR_MIN_MAJOR: u32 = 4;
pub const RADARR_MAX_MAJOR: u32 = 6;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RadarrVersion {
    pub major: u32,
}

pub fn parse_radarr_version(raw: &str) -> Result<RadarrVersion, ArrError> {
    let major = raw
        .trim()
        .split('.')
        .next()
        .and_then(|m| m.parse::<u32>().ok());
    match major {
        Some(n) if (RADARR_MIN_MAJOR..=RADARR_MAX_MAJOR).contains(&n) => {
            Ok(RadarrVersion { major: n })
        }
        Some(n) if n < RADARR_MIN_MAJOR => Err(ArrError::Version(format!(
            "Radarr {raw} is older than v{RADARR_MIN_MAJOR}"
        ))),
        Some(_) => Err(ArrError::Version(format!(
            "Radarr {raw} is newer than the supported v{RADARR_MIN_MAJOR} to v{RADARR_MAX_MAJOR}"
        ))),
        None => Err(ArrError::Version(format!(
            "cannot read a version from {raw:?}"
        ))),
    }
}

/// Read `GET /api/v3/system/status` (a read, never gated).
pub fn detect_radarr_version(instance: &Instance) -> Result<RadarrVersion, ArrError> {
    let t = UreqTransport::new(Duration::from_secs(30));
    let raw = raw_version(&t, instance)?;
    parse_radarr_version(&raw).map_err(|e| ArrError::Version(format!("{}: {e}", instance.name)))
}

/// The movie calls. Values are raw arr resources.
pub trait RadarrApi {
    fn list_movies(&self) -> Result<Vec<Value>, ArrError>;
    fn list_tags(&self) -> Result<Vec<Value>, ArrError>;
    fn update_movie(&self, movie: &Value) -> Result<Written<Value>, ArrError>;
    fn set_movie_monitored(
        &self,
        movie: &Value,
        monitored: bool,
    ) -> Result<Written<Value>, ArrError>;
    fn delete_movie_file(&self, file_id: i64) -> Result<Written<()>, ArrError>;
    fn search_movies(&self, movie_ids: &[i64]) -> Result<Written<Value>, ArrError>;
    /// `POST /api/v3/movie` for a disk movie record: monitored, no search.
    /// The body comes from [`movie_add_body`]; the closed disk gate skips it.
    fn add_movie(
        &self,
        disk_movie: &Value,
        quality_profile_id: i64,
        root_folder_path: &str,
    ) -> Result<Written<Value>, ArrError>;
}

/// Body for `POST /api/v3/movie` from a disk movie record (WI-4938, I1).
///
/// Keeps the record's identity fields (`tmdbId`, `title`, `year`, ...) and
/// drops the disk-local ones (`id`, `path`, `movieFile`), so Radarr assigns
/// its own. The caller's quality profile and root folder replace the disk
/// values. The movie is monitored and the add does not search.
pub fn movie_add_body(
    disk_movie: &Value,
    quality_profile_id: i64,
    root_folder_path: &str,
) -> Result<Value, ArrError> {
    let shape = |expected: &'static str| ArrError::Shape {
        instance: String::new(),
        path: "/movie".into(),
        expected,
    };
    let obj = disk_movie
        .as_object()
        .ok_or_else(|| shape("a JSON object"))?;
    let tmdb_ok = obj.get("tmdbId").and_then(Value::as_i64).is_some();
    let title_ok = obj
        .get("title")
        .and_then(Value::as_str)
        .is_some_and(|t| !t.is_empty());
    if !tmdb_ok || !title_ok {
        return Err(shape(
            "a movie with an integer tmdbId and a non-empty title",
        ));
    }
    let mut body = obj.clone();
    for field in ["id", "path", "movieFile"] {
        body.remove(field);
    }
    body.insert("qualityProfileId".into(), json!(quality_profile_id));
    body.insert("rootFolderPath".into(), json!(root_folder_path));
    body.insert("monitored".into(), json!(true));
    body.insert("addOptions".into(), json!({"searchForMovie": false}));
    Ok(Value::Object(body))
}

/// `/api/v3` Radarr backend. Same gate as [`SonarrV3`].
pub struct RadarrV3 {
    inner: SonarrV3,
}

impl RadarrV3 {
    pub fn new(instance: Instance) -> Self {
        Self {
            inner: SonarrV3::new(instance),
        }
    }
    pub fn with_allow_writes(mut self, allow: bool) -> Self {
        self.inner = self.inner.with_allow_writes(allow);
        self
    }
    pub fn writes_allowed(&self) -> bool {
        self.inner.writes_allowed()
    }
    pub fn skipped_writes(&self) -> u64 {
        self.inner.skipped_writes()
    }
    pub fn skipped_log(&self) -> Vec<(String, String)> {
        self.inner.skipped_log()
    }
}

impl RadarrV3 {
    /// `GET /api/v3/qualityprofile`, raw.
    pub fn quality_profiles(&self) -> Result<Vec<Value>, ArrError> {
        self.inner.quality_profiles()
    }
    /// `GET /api/v3/qualitydefinition`, raw.
    pub fn quality_definitions(&self) -> Result<Vec<Value>, ArrError> {
        self.inner.quality_definitions()
    }
    /// `GET /api/v3/parse?title=`, raw.
    pub fn parse_title(&self, title: &str) -> Result<Value, ArrError> {
        self.inner.parse_title(title)
    }
}

impl RadarrApi for RadarrV3 {
    fn list_movies(&self) -> Result<Vec<Value>, ArrError> {
        self.inner.list("/movie", "")
    }
    fn list_tags(&self) -> Result<Vec<Value>, ArrError> {
        self.inner.list("/tag", "")
    }
    fn update_movie(&self, movie: &Value) -> Result<Written<Value>, ArrError> {
        let id = crate::id_of(movie)?;
        self.inner
            .write_object("PUT", &format!("/movie/{id}"), Some(movie))
    }
    fn set_movie_monitored(
        &self,
        movie: &Value,
        monitored: bool,
    ) -> Result<Written<Value>, ArrError> {
        let mut body = movie.clone();
        if let Some(o) = body.as_object_mut() {
            o.insert("monitored".into(), json!(monitored));
        }
        self.update_movie(&body)
    }
    fn delete_movie_file(&self, file_id: i64) -> Result<Written<()>, ArrError> {
        self.inner
            .write_unit("DELETE", &format!("/moviefile/{file_id}"), "")
    }
    fn search_movies(&self, movie_ids: &[i64]) -> Result<Written<Value>, ArrError> {
        let body = json!({"name": "MoviesSearch", "movieIds": movie_ids});
        self.inner.write_object("POST", "/command", Some(&body))
    }
    fn add_movie(
        &self,
        disk_movie: &Value,
        quality_profile_id: i64,
        root_folder_path: &str,
    ) -> Result<Written<Value>, ArrError> {
        let body = movie_add_body(disk_movie, quality_profile_id, root_folder_path)?;
        self.inner.write_object("POST", "/movie", Some(&body))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Hand-written Radarr v5 movie resource (shape only, not captured from a
    /// live instance; the repo has no recorded Radarr payload yet).
    fn disk_movie() -> Value {
        json!({
            "id": 42,
            "title": "The Matrix",
            "originalTitle": "The Matrix",
            "year": 1999,
            "tmdbId": 603,
            "imdbId": "tt0133093",
            "path": "/mnt/disk/Movies/The Matrix (1999)",
            "rootFolderPath": "/mnt/disk/Movies",
            "qualityProfileId": 1,
            "monitored": false,
            "hasFile": true,
            "movieFile": {"id": 7, "movieId": 42, "relativePath": "The Matrix.mkv"},
            "tags": [3],
            "genres": ["Action", "Science Fiction"]
        })
    }

    #[test]
    fn body_strips_disk_identity_and_sets_add_options() {
        let body = movie_add_body(&disk_movie(), 4, "/srv/nzb/movies").unwrap();
        for gone in ["id", "path", "movieFile"] {
            assert!(body.get(gone).is_none(), "{gone} must be stripped");
        }
        assert_eq!(body["tmdbId"], 603);
        assert_eq!(body["title"], "The Matrix");
        assert_eq!(body["year"], 1999);
        assert_eq!(body["qualityProfileId"], 4);
        assert_eq!(body["rootFolderPath"], "/srv/nzb/movies");
        assert_eq!(body["monitored"], true);
        assert_eq!(body["addOptions"], json!({"searchForMovie": false}));
    }

    #[test]
    fn body_needs_tmdb_id_and_title() {
        let mut no_tmdb = disk_movie();
        no_tmdb.as_object_mut().unwrap().remove("tmdbId");
        assert!(matches!(
            movie_add_body(&no_tmdb, 4, "/x"),
            Err(ArrError::Shape { .. })
        ));
        let mut blank = disk_movie();
        blank["title"] = json!("");
        assert!(matches!(
            movie_add_body(&blank, 4, "/x"),
            Err(ArrError::Shape { .. })
        ));
        assert!(matches!(
            movie_add_body(&json!([1, 2]), 4, "/x"),
            Err(ArrError::Shape { .. })
        ));
    }
}
