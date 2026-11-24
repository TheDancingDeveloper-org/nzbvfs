//! Sonarr client on `/api/v3` (WI-4536).
//!
//! Sonarr v4 and v5 both serve `/api/v3`. The calls sit behind [`SonarrApi`] so
//! a `/api/v5` backend can be added later. HARD RULE: nothing is written to the
//! legacy ("disk") instance unless the caller opens its gate; the gate is
//! closed by default and lives in one place, [`SonarrV3::send`].

mod transport;
mod version;

pub use transport::{Request, Response, Transport, UreqTransport};
pub use version::{ArrVersion, detect_pair, detect_version, parse_version};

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
    pub api_key: String,
    pub side: Side,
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
    fn create_tag(&self, label: &str) -> Result<Value, ArrError>;
    fn update_series(&self, series: &Value) -> Result<Value, ArrError>;
    fn delete_series(&self, series_id: i64, delete_files: bool) -> Result<(), ArrError>;
    fn add_series(&self, series: &Value) -> Result<Value, ArrError>;
    fn list_episodes(&self, series_id: i64) -> Result<Vec<Value>, ArrError>;
    fn list_episode_files(&self, series_id: i64) -> Result<Vec<Value>, ArrError>;
    fn set_episode_monitored(&self, episode: &Value, monitored: bool) -> Result<Value, ArrError>;
    fn delete_episode_file(&self, file_id: i64) -> Result<(), ArrError>;
    fn search_episodes(&self, episode_ids: &[i64]) -> Result<Value, ArrError>;
    fn mark_grab_failed(&self, history_id: i64) -> Result<(), ArrError>;
}

/// `/api/v3` backend (Sonarr v4 and v5).
pub struct SonarrV3<T: Transport> {
    instance: Instance,
    transport: T,
    allow_writes: bool,
    skipped: AtomicU64,
    skipped_log: Mutex<Vec<(String, String)>>,
}

impl<T: Transport> SonarrV3<T> {
    /// Writes are blocked on a disk instance and allowed on an nzb instance.
    pub fn new(instance: Instance, transport: T) -> Self {
        let allow_writes = instance.side == Side::Nzb;
        Self {
            instance,
            transport,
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
    ) -> Result<Value, ArrError> {
        if method != "GET" && !self.allow_writes {
            self.skipped.fetch_add(1, Ordering::Relaxed);
            if let Ok(mut log) = self.skipped_log.lock() {
                log.push((method.to_string(), path.to_string()));
            }
            log::info!(
                "{}: skipped write (gate closed): {method} {path}",
                self.instance.name
            );
            let mut reply = body.cloned().unwrap_or_else(|| json!({}));
            if let Some(obj) = reply.as_object_mut() {
                obj.entry("id").or_insert(json!(0));
            }
            return Ok(reply);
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
            return Ok(Value::Null);
        }
        serde_json::from_slice(&resp.body).map_err(|_| ArrError::Shape {
            instance: self.instance.name.clone(),
            path: path.to_string(),
            expected: "valid JSON",
        })
    }

    fn list(&self, path: &str, query: &str) -> Result<Vec<Value>, ArrError> {
        match self.send("GET", path, query, None)? {
            Value::Array(items) => Ok(items),
            _ => Err(self.shape(path, "a JSON array")),
        }
    }

    fn object(&self, path: &str, value: Value) -> Result<Value, ArrError> {
        if value.is_object() {
            Ok(value)
        } else {
            Err(self.shape(path, "a JSON object"))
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

impl<T: Transport> SonarrApi for SonarrV3<T> {
    fn list_series(&self) -> Result<Vec<Value>, ArrError> {
        self.list("/series", "")
    }
    fn list_tags(&self) -> Result<Vec<Value>, ArrError> {
        self.list("/tag", "")
    }
    fn create_tag(&self, label: &str) -> Result<Value, ArrError> {
        let v = self.send("POST", "/tag", "", Some(&json!({ "label": label })))?;
        self.object("/tag", v)
    }
    fn update_series(&self, series: &Value) -> Result<Value, ArrError> {
        let path = format!("/series/{}", id_of(series)?);
        let v = self.send("PUT", &path, "", Some(series))?;
        self.object(&path, v)
    }
    fn delete_series(&self, series_id: i64, delete_files: bool) -> Result<(), ArrError> {
        let q = format!("deleteFiles={delete_files}");
        self.send("DELETE", &format!("/series/{series_id}"), &q, None)
            .map(|_| ())
    }
    /// Unmonitored, no search; the caller monitors the one episode it needs.
    fn add_series(&self, series: &Value) -> Result<Value, ArrError> {
        let mut body = series.clone();
        let obj = body
            .as_object_mut()
            .ok_or_else(|| self.shape("/series", "a JSON object"))?;
        obj.insert("monitored".into(), json!(false));
        obj.insert(
            "addOptions".into(),
            json!({"monitor": "none", "searchForMissingEpisodes": false, "searchForCutoffUnmetEpisodes": false}),
        );
        let v = self.send("POST", "/series", "", Some(&body))?;
        self.object("/series", v)
    }
    fn list_episodes(&self, series_id: i64) -> Result<Vec<Value>, ArrError> {
        self.list("/episode", &format!("seriesId={series_id}"))
    }
    fn list_episode_files(&self, series_id: i64) -> Result<Vec<Value>, ArrError> {
        self.list("/episodefile", &format!("seriesId={series_id}"))
    }
    fn set_episode_monitored(&self, episode: &Value, monitored: bool) -> Result<Value, ArrError> {
        let path = format!("/episode/{}", id_of(episode)?);
        let mut body = episode.clone();
        if let Some(obj) = body.as_object_mut() {
            obj.insert("monitored".into(), json!(monitored));
        }
        let v = self.send("PUT", &path, "", Some(&body))?;
        self.object(&path, v)
    }
    fn delete_episode_file(&self, file_id: i64) -> Result<(), ArrError> {
        self.send("DELETE", &format!("/episodefile/{file_id}"), "", None)
            .map(|_| ())
    }
    fn search_episodes(&self, episode_ids: &[i64]) -> Result<Value, ArrError> {
        let body = json!({"name": "EpisodeSearch", "episodeIds": episode_ids});
        let v = self.send("POST", "/command", "", Some(&body))?;
        self.object("/command", v)
    }
    fn mark_grab_failed(&self, history_id: i64) -> Result<(), ArrError> {
        self.send("POST", &format!("/history/failed/{history_id}"), "", None)
            .map(|_| ())
    }
}
