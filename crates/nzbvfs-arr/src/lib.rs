//! Sonarr client on `/api/v3` (WI-4536).
//!
//! Sonarr v4 and v5 both serve `/api/v3`. The calls sit behind [`SonarrApi`] so
//! a `/api/v5` backend can be added later. HARD RULE: nothing is written to the
//! legacy ("disk") instance unless the caller opens its gate; the gate is
//! closed by default and lives in one place, [`SonarrV3::send`].

mod copy;
mod mirror;
mod radarr;
mod transport;
mod version;

pub use copy::{
    CopyOptions, CopyReport, IndexerSecrets, Kind, NeedsSecrets, Outcome, ReportItem, SettingsApi,
    copy_settings, copy_settings_with_secrets, indexer_for_target, naming_for_target,
    profile_for_target,
};
pub use mirror::mirror_series_body;
pub use radarr::{RadarrApi, RadarrV3, RadarrVersion, detect_radarr_version, parse_radarr_version};
use transport::{Request, Transport, UreqTransport};
pub use version::{ArrVersion, detect_pair, detect_version, parse_version, read_version_string};

use std::time::Duration;

use serde_json::{Value, json};
use std::fmt;
use std::sync::Mutex;
use std::sync::atomic::{AtomicU64, Ordering};

pub const API_PATH: &str = "/api/v3";

#[derive(Debug)]
pub enum ArrError {
    Transport(String),
    Api {
        instance: String,
        method: String,
        path: String,
        status: u16,
        body: String,
    },
    Shape {
        instance: String,
        path: String,
        expected: &'static str,
    },
    Version(String),
}

impl fmt::Display for ArrError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Transport(m) => write!(f, "transport error: {m}"),
            Self::Api {
                instance,
                method,
                path,
                status,
                body,
            } => {
                write!(f, "{instance}: {method} {path} -> {status}: {body}")
            }
            Self::Shape {
                instance,
                path,
                expected,
            } => {
                write!(f, "{instance}: {path}: expected {expected}")
            }
            Self::Version(m) => write!(f, "unsupported arr version: {m}"),
        }
    }
}
impl std::error::Error for ArrError {}

/// Which Sonarr an instance is. The disk instance is the user's legacy one.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Side {
    Disk,
    Nzb,
}

#[derive(Clone)]
pub struct Instance {
    pub name: String,
    pub base_url: String,
    pub(crate) api_key: String,
    pub side: Side,
}

impl Instance {
    pub fn new(
        name: impl Into<String>,
        base_url: impl Into<String>,
        api_key: impl Into<String>,
        side: Side,
    ) -> Self {
        Self {
            name: name.into(),
            base_url: base_url.into(),
            api_key: api_key.into(),
            side,
        }
    }
}

/// Result of a mutating call: applied with the arr's reply, or skipped by the
/// closed disk gate (nothing was sent).
#[derive(Debug, Clone, PartialEq)]
pub enum Written<T> {
    Applied(T),
    Skipped,
}

impl<T> Written<T> {
    pub fn is_skipped(&self) -> bool {
        matches!(self, Self::Skipped)
    }
    pub fn applied(self) -> Option<T> {
        match self {
            Self::Applied(v) => Some(v),
            Self::Skipped => None,
        }
    }
}

impl fmt::Debug for Instance {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Instance")
            .field("name", &self.name)
            .field("base_url", &self.base_url)
            .field("api_key", &"<redacted>")
            .field("side", &self.side)
            .finish()
    }
}

/// The calls arr-sync uses. Values are the raw arr resources, so a PUT sends
/// back every field it received.
pub trait SonarrApi {
    fn list_series(&self) -> Result<Vec<Value>, ArrError>;
    fn list_tags(&self) -> Result<Vec<Value>, ArrError>;
    fn create_tag(&self, label: &str) -> Result<Written<Value>, ArrError>;
    fn update_series(&self, series: &Value) -> Result<Written<Value>, ArrError>;
    fn delete_series(&self, series_id: i64, delete_files: bool) -> Result<Written<()>, ArrError>;
    fn add_series(&self, series: &Value) -> Result<Written<Value>, ArrError>;
    /// POST a mirror body from [`mirror_series_body`] as built: monitored,
    /// seasons as on disk, no search. Goes through the same write gate.
    fn add_series_mirrored(&self, body: &Value) -> Result<Written<Value>, ArrError>;
    fn list_episodes(&self, series_id: i64) -> Result<Vec<Value>, ArrError>;
    fn list_episode_files(&self, series_id: i64) -> Result<Vec<Value>, ArrError>;
    fn set_episode_monitored(
        &self,
        episode: &Value,
        monitored: bool,
    ) -> Result<Written<Value>, ArrError>;
    fn delete_episode_file(&self, file_id: i64) -> Result<Written<()>, ArrError>;
    fn search_episodes(&self, episode_ids: &[i64]) -> Result<Written<Value>, ArrError>;
    /// `SeriesSearch` command: search every monitored episode of one series.
    fn search_series(&self, series_id: i64) -> Result<Written<Value>, ArrError>;
    fn mark_grab_failed(&self, history_id: i64) -> Result<Written<()>, ArrError>;
    /// Newest-first history records for one episode, grabs and failures alike.
    fn list_episode_history(&self, episode_id: i64) -> Result<Vec<Value>, ArrError>;
    /// The Add Series search, by term (`tvdb:<id>`).
    fn lookup_series(&self, term: &str) -> Result<Vec<Value>, ArrError>;
    fn list_root_folders(&self) -> Result<Vec<Value>, ArrError>;
    fn list_quality_profiles(&self) -> Result<Vec<Value>, ArrError>;
    /// True when media management names a recycle bin, so a delete is
    /// recoverable. A read.
    fn recycle_bin_configured(&self) -> Result<bool, ArrError>;
}

/// `/api/v3` backend (Sonarr v4 and v5).
pub struct SonarrV3 {
    instance: Instance,
    transport: Box<dyn Transport>,
    allow_writes: bool,
    skipped: AtomicU64,
    skipped_log: Mutex<Vec<(String, String)>>,
}

impl SonarrV3 {
    /// Writes are blocked on a disk instance and allowed on an nzb instance.
    pub fn new(instance: Instance) -> Self {
        let allow_writes = instance.side == Side::Nzb;
        Self {
            instance,
            transport: Box::new(UreqTransport::new(Duration::from_secs(30))),
            allow_writes,
            skipped: AtomicU64::new(0),
            skipped_log: Mutex::new(Vec::new()),
        }
    }

    /// Open the gate. Only the disk instance needs this; a caller must pass
    /// the explicit "allow disk writes" setting, never a default.
    pub fn with_allow_writes(mut self, allow: bool) -> Self {
        self.allow_writes = allow;
        self
    }

    pub fn writes_allowed(&self) -> bool {
        self.allow_writes
    }

    /// Number of mutating calls the closed gate skipped.
    pub fn skipped_writes(&self) -> u64 {
        self.skipped.load(Ordering::Relaxed)
    }

    /// `(method, path)` of each skipped write, oldest first.
    pub fn skipped_log(&self) -> Vec<(String, String)> {
        self.skipped_log
            .lock()
            .map(|g| g.clone())
            .unwrap_or_default()
    }

    /// The single chokepoint: every call, read or write, goes through here.
    fn send(
        &self,
        method: &str,
        path: &str,
        query: &str,
        body: Option<&Value>,
    ) -> Result<Option<Value>, ArrError> {
        if method != "GET" && !self.allow_writes {
            self.skipped.fetch_add(1, Ordering::Relaxed);
            if let Ok(mut log) = self.skipped_log.lock() {
                log.push((method.to_string(), path.to_string()));
            }
            log::info!(
                "{}: skipped write (gate closed): {method} {path}",
                self.instance.name
            );
            return Ok(None);
        }
        let mut url = format!(
            "{}{API_PATH}{path}",
            self.instance.base_url.trim_end_matches('/')
        );
        if !query.is_empty() {
            url.push('?');
            url.push_str(query);
        }
        let req = Request {
            method: method.to_string(),
            url,
            api_key: self.instance.api_key.clone(),
            body: body.map(|b| b.to_string().into_bytes()),
        };
        let resp = self.transport.send(&req).map_err(ArrError::Transport)?;
        if resp.status >= 400 {
            return Err(ArrError::Api {
                instance: self.instance.name.clone(),
                method: method.to_string(),
                path: path.to_string(),
                status: resp.status,
                body: String::from_utf8_lossy(&resp.body).into_owned(),
            });
        }
        if resp.status == 204 || resp.body.is_empty() {
            return Ok(Some(Value::Null));
        }
        serde_json::from_slice(&resp.body)
            .map(Some)
            .map_err(|_| ArrError::Shape {
                instance: self.instance.name.clone(),
                path: path.to_string(),
                expected: "valid JSON",
            })
    }

    fn list(&self, path: &str, query: &str) -> Result<Vec<Value>, ArrError> {
        match self.send("GET", path, query, None)? {
            Some(Value::Array(items)) => Ok(items),
            _ => Err(self.shape(path, "a JSON array")),
        }
    }

    /// A write that must answer with a JSON object.
    fn write_object(
        &self,
        method: &str,
        path: &str,
        body: Option<&Value>,
    ) -> Result<Written<Value>, ArrError> {
        match self.send(method, path, "", body)? {
            None => Ok(Written::Skipped),
            Some(v) if v.is_object() => Ok(Written::Applied(v)),
            Some(_) => Err(self.shape(path, "a JSON object")),
        }
    }

    /// A write whose reply body is ignored.
    fn write_unit(&self, method: &str, path: &str, query: &str) -> Result<Written<()>, ArrError> {
        Ok(match self.send(method, path, query, None)? {
            None => Written::Skipped,
            Some(_) => Written::Applied(()),
        })
    }

    /// `GET /api/v3/qualityprofile`: raw profile resources (Sonarr and Radarr).
    pub fn quality_profiles(&self) -> Result<Vec<Value>, ArrError> {
        self.list("/qualityprofile", "")
    }

    /// `GET /api/v3/qualitydefinition`: per-quality size limits (MB per minute
    /// of runtime), raw. A read; the gate does not apply.
    pub fn quality_definitions(&self) -> Result<Vec<Value>, ArrError> {
        self.list("/qualitydefinition", "")
    }

    /// `GET /api/v3/parse?title=`: what the arr itself parses from a release
    /// title. A read, used to measure the parser against the arr.
    pub fn parse_title(&self, title: &str) -> Result<Value, ArrError> {
        match self.send(
            "GET",
            "/parse",
            &format!("title={}", encode_query(title)),
            None,
        )? {
            Some(v @ Value::Object(_)) => Ok(v),
            _ => Err(self.shape("/parse", "a JSON object")),
        }
    }

    /// `GET /api/v3/customformat`: raw custom formats. A read.
    pub fn custom_formats(&self) -> Result<Vec<Value>, ArrError> {
        self.list("/customformat", "")
    }

    /// `GET /api/v3/indexer`: raw indexers (secret fields come back masked). A read.
    pub fn indexers(&self) -> Result<Vec<Value>, ArrError> {
        self.list("/indexer", "")
    }

    /// `GET /api/v3/config/naming`: the naming config object. A read.
    pub fn naming(&self) -> Result<Value, ArrError> {
        match self.send("GET", "/config/naming", "", None)? {
            Some(v @ Value::Object(_)) => Ok(v),
            _ => Err(self.shape("/config/naming", "a JSON object")),
        }
    }

    fn shape(&self, path: &str, expected: &'static str) -> ArrError {
        ArrError::Shape {
            instance: self.instance.name.clone(),
            path: path.to_string(),
            expected,
        }
    }
}

fn id_of(v: &Value) -> Result<i64, ArrError> {
    v.get("id").and_then(Value::as_i64).ok_or(ArrError::Shape {
        instance: String::new(),
        path: "id".into(),
        expected: "a resource with an integer id",
    })
}

impl SonarrApi for SonarrV3 {
    fn list_series(&self) -> Result<Vec<Value>, ArrError> {
        self.list("/series", "")
    }
    fn list_tags(&self) -> Result<Vec<Value>, ArrError> {
        self.list("/tag", "")
    }
    fn create_tag(&self, label: &str) -> Result<Written<Value>, ArrError> {
        self.write_object("POST", "/tag", Some(&json!({ "label": label })))
    }
    fn update_series(&self, series: &Value) -> Result<Written<Value>, ArrError> {
        let path = format!("/series/{}", id_of(series)?);
        self.write_object("PUT", &path, Some(series))
    }
    fn delete_series(&self, series_id: i64, delete_files: bool) -> Result<Written<()>, ArrError> {
        let q = format!("deleteFiles={delete_files}");
        self.write_unit("DELETE", &format!("/series/{series_id}"), &q)
    }
    /// Unmonitored, no search; the caller monitors the one episode it needs.
    fn add_series(&self, series: &Value) -> Result<Written<Value>, ArrError> {
        let mut body = series.clone();
        let obj = body
            .as_object_mut()
            .ok_or_else(|| self.shape("/series", "a JSON object"))?;
        obj.insert("monitored".into(), json!(false));
        obj.insert(
            "addOptions".into(),
            json!({"monitor": "none", "searchForMissingEpisodes": false, "searchForCutoffUnmetEpisodes": false}),
        );
        self.write_object("POST", "/series", Some(&body))
    }
    fn add_series_mirrored(&self, body: &Value) -> Result<Written<Value>, ArrError> {
        self.write_object("POST", "/series", Some(body))
    }
    fn list_episodes(&self, series_id: i64) -> Result<Vec<Value>, ArrError> {
        self.list("/episode", &format!("seriesId={series_id}"))
    }
    fn list_episode_files(&self, series_id: i64) -> Result<Vec<Value>, ArrError> {
        self.list("/episodefile", &format!("seriesId={series_id}"))
    }
    fn set_episode_monitored(
        &self,
        episode: &Value,
        monitored: bool,
    ) -> Result<Written<Value>, ArrError> {
        let path = format!("/episode/{}", id_of(episode)?);
        let mut body = episode.clone();
        if let Some(obj) = body.as_object_mut() {
            obj.insert("monitored".into(), json!(monitored));
        }
        self.write_object("PUT", &path, Some(&body))
    }
    fn delete_episode_file(&self, file_id: i64) -> Result<Written<()>, ArrError> {
        self.write_unit("DELETE", &format!("/episodefile/{file_id}"), "")
    }
    fn search_episodes(&self, episode_ids: &[i64]) -> Result<Written<Value>, ArrError> {
        let body = json!({"name": "EpisodeSearch", "episodeIds": episode_ids});
        self.write_object("POST", "/command", Some(&body))
    }
    fn search_series(&self, series_id: i64) -> Result<Written<Value>, ArrError> {
        let body = json!({"name": "SeriesSearch", "seriesId": series_id});
        self.write_object("POST", "/command", Some(&body))
    }
    fn mark_grab_failed(&self, history_id: i64) -> Result<Written<()>, ArrError> {
        self.write_unit("POST", &format!("/history/failed/{history_id}"), "")
    }
    fn list_episode_history(&self, episode_id: i64) -> Result<Vec<Value>, ArrError> {
        let query =
            format!("episodeId={episode_id}&pageSize=250&sortKey=date&sortDirection=descending");
        match self.send("GET", "/history", &query, None)? {
            Some(Value::Array(items)) => Ok(items),
            Some(Value::Object(mut page)) => match page.remove("records") {
                Some(Value::Array(items)) => Ok(items),
                _ => Err(self.shape("/history", "history records")),
            },
            _ => Err(self.shape("/history", "history records")),
        }
    }
    fn lookup_series(&self, term: &str) -> Result<Vec<Value>, ArrError> {
        self.list("/series/lookup", &format!("term={}", encode_query(term)))
    }
    fn list_root_folders(&self) -> Result<Vec<Value>, ArrError> {
        self.list("/rootfolder", "")
    }
    fn list_quality_profiles(&self) -> Result<Vec<Value>, ArrError> {
        self.list("/qualityprofile", "")
    }
    fn recycle_bin_configured(&self) -> Result<bool, ArrError> {
        match self.send("GET", "/config/mediamanagement", "", None)? {
            Some(Value::Object(config)) => Ok(config
                .get("recycleBin")
                .and_then(Value::as_str)
                .is_some_and(|p| !p.trim().is_empty())),
            _ => Err(self.shape("/config/mediamanagement", "a JSON object")),
        }
    }
}

/// Percent-encode a query value (everything but unreserved characters).
fn encode_query(v: &str) -> String {
    let mut out = String::new();
    for b in v.bytes() {
        if b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.' | b'~') {
            out.push(b as char);
        } else {
            out.push_str(&format!("%{b:02X}"));
        }
    }
    out
}
