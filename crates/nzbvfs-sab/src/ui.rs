//! The GUI status API (WI-4545, design `docs/design/gui-2026-11-24.md` §4).
//!
//! JSON under `/api/ui/`. By operator decision (2026-11-24) reads are open:
//! every GET needs no key. Every state-changing route (re-check a title,
//! pause and resume intake) needs the API key, as an `X-Api-Key` header or as
//! the HttpOnly, SameSite=Strict cookie that `POST /api/ui/session` sets after
//! the key is submitted once. Without either it answers 401. A cookie-
//! authenticated POST must also carry a same-origin `Origin` or `Referer`.
//! Nothing here returns the key.

use super::*;

const PREFIX: &str = "/api/ui/";
/// A pending job older than this is reported under "needs attention".
const STUCK_AFTER_SECS: i64 = 3600;
/// The most rows `limit` can ask for.
const MAX_LIMIT: usize = 500;
const DEFAULT_LIMIT: usize = 100;

fn not_found() -> Response {
    Response::json(404, &json!({"error": "not found"}))
}

fn bad(status: u16, message: &str) -> Response {
    Response::json(status, &json!({"error": message}))
}

/// A browser sends `Origin` on every cross-origin POST and on same-origin
/// ones from modern engines. When it is present its host must be ours.
/// With neither header, only a header-key client (`strict` false) passes.
fn same_origin(request: &Request, strict: bool) -> bool {
    let Some(origin) = request
        .header("origin")
        .or_else(|| request.header("referer"))
    else {
        return !strict;
    };
    let host = request.header("host").unwrap_or("");
    let rest = origin.split_once("://").map_or(origin, |(_, rest)| rest);
    let origin_host = rest.split('/').next().unwrap_or("");
    !host.is_empty() && origin_host.eq_ignore_ascii_case(host)
}

const COOKIE: &str = "nzbvfs_ui";

/// The session cookie value: derived from the key, never the key itself.
fn session_token(key: &str) -> String {
    use sha2::{Digest, Sha256};
    let digest = Sha256::digest([b"nzbvfs-ui-session\0".as_slice(), key.as_bytes()].concat());
    digest.iter().map(|byte| format!("{byte:02x}")).collect()
}

fn cookie_value(request: &Request) -> Option<&str> {
    request.header("cookie")?.split(';').find_map(|pair| {
        let (name, value) = pair.trim().split_once('=')?;
        (name == COOKIE).then_some(value)
    })
}

enum Auth {
    Header,
    Cookie,
}

pub(super) fn limit_of(request: &Request) -> usize {
    match unsigned_param(request, "limit") {
        0 => DEFAULT_LIMIT,
        n => n.min(MAX_LIMIT),
    }
}

/// The process name for a pid, where the daemon can see `/proc`.
fn client_name(pid: u32) -> Option<String> {
    if pid == 0 {
        return None;
    }
    std::fs::read_to_string(format!("/proc/{pid}/comm"))
        .ok()
        .map(|name| name.trim().to_string())
        .filter(|name| !name.is_empty())
}

pub use nzbvfs_catalog::{EpisodeOwner, SyncSnapshot};

pub type SyncViewFn = std::sync::Arc<dyn Fn() -> SyncSnapshot + Send + Sync>;

impl<S: ByteSource + 'static> SabService<S> {
    /// Where the Sync page reads arr versions, the ladder step and owners
    /// (read-only; default: nothing known).
    pub fn with_sync_view(self, view: SyncViewFn) -> Self {
        let _ = self.inner.sync_view.set(view);
        self
    }

    pub(super) fn sync_enabled_pub(&self) -> bool {
        self.sync_enabled()
    }

    /// The Sync page's data. Read-only: it touches no arr and no catalogue row.
    pub(super) fn sync_json(&self) -> Value {
        let snap = self.inner.sync_view.get().map(|f| f()).unwrap_or_default();
        let swaps = self.inner.catalog.active_swaps().unwrap_or_default();
        json!({
            "enabled": true,
            "step": if snap.step.is_empty() { Value::Null } else { json!(snap.step) },
            "arrs": snap.arrs.iter().map(|(n, v)| json!({"name": n, "version": v})).collect::<Vec<_>>(),
            "owners": snap.owners.iter().map(|o| json!({
                "series": o.series, "season": o.season, "episode": o.episode,
                "owner": o.owner, "reason": o.reason})).collect::<Vec<_>>(),
            "swaps": swaps.iter().map(|w| json!({
                "series": w.series_key, "season": w.season, "episode": w.episode,
                "direction": w.direction, "step": w.step, "last_error": w.last_error.as_deref().map(nzbvfs_catalog::redact_secrets),
                "started_at": w.started_at, "updated_at": w.updated_at})).collect::<Vec<_>>(),
        })
    }

    /// Turn the sync routes on (default off: they answer 404).
    pub fn with_sync_enabled(self, enabled: bool) -> Self {
        let _ = self.inner.sync_enabled.set(enabled);
        self
    }

    /// Where environment and config-file values come from (default: the
    /// process environment and no config file).
    pub fn with_settings(self, resolver: crate::settings::SettingsResolver) -> Self {
        let _ = self.inner.settings.set(resolver);
        self
    }

    fn resolver(&self) -> crate::settings::SettingsResolver {
        self.inner
            .settings
            .get()
            .cloned()
            .unwrap_or_else(|| crate::settings::SettingsResolver::new(Value::Null))
    }

    /// Every setting with its source and lock state. A secret's value is
    /// never included, only whether it is set.
    pub(super) fn settings_list(&self) -> Vec<Value> {
        let resolver = self.resolver();
        let stored = self.inner.catalog.settings_all().unwrap_or_default();
        crate::settings::SETTINGS
            .iter()
            .map(|def| {
                let (source, value) = resolver.effective(def, &stored);
                json!({
                    "key": def.key,
                    "group": def.group,
                    "label": def.label,
                    "value": if def.secret { Value::Null } else { json!(value) },
                    "secret": def.secret,
                    "set": value.is_some(),
                    "source": source.as_str(),
                    "locked": source.locked(),
                })
            })
            .collect()
    }

    /// `POST /api/ui/settings`: a JSON object or a form of `key=value`.
    /// Checks every key first, so a refused write changes nothing. A blank
    /// secret keeps what is stored; `null` (JSON) or a blank other value
    /// resets a key to its default.
    fn ui_settings_write(&self, request: &Request) -> Response {
        use crate::settings::{find, validate};
        let pairs: Vec<(String, Option<String>)> =
            match serde_json::from_slice::<Value>(&request.body) {
                Ok(Value::Object(map)) => map
                    .into_iter()
                    .map(|(k, v)| match v {
                        Value::Null => (k, None),
                        Value::String(s) => (k, Some(s)),
                        other => (k, Some(other.to_string())),
                    })
                    .collect(),
                Ok(_) => return bad(400, "expected a JSON object of settings"),
                Err(_) => String::from_utf8_lossy(&request.body)
                    .split('&')
                    .filter(|pair| !pair.is_empty())
                    .map(|pair| match pair.split_once('=') {
                        Some((k, v)) => (
                            crate::http::percent_decode(k),
                            Some(crate::http::percent_decode(v)),
                        ),
                        None => (crate::http::percent_decode(pair), Some(String::new())),
                    })
                    .collect(),
            };
        let resolver = self.resolver();
        let mut changes: Vec<(&'static str, Option<String>)> = Vec::new();
        for (key, value) in pairs {
            let Some(def) = find(&key) else {
                return bad(400, "unknown setting");
            };
            if let Some((source, _)) = resolver.locked(def) {
                return bad(
                    409,
                    &format!(
                        "{} is set by the {} and cannot be changed here",
                        def.key,
                        source.as_str()
                    ),
                );
            }
            match value {
                None => changes.push((def.key, None)),
                Some(text) if text.trim().is_empty() => {
                    if !def.secret {
                        changes.push((def.key, None));
                    }
                }
                Some(text) => match validate(def, &text) {
                    Ok(clean) => changes.push((def.key, Some(clean))),
                    Err(message) => return bad(400, &message),
                },
            }
        }
        let stored = self.inner.catalog.settings_all().unwrap_or_default();
        let effective = |key: &str| -> Option<String> {
            if let Some((_, v)) = changes.iter().find(|(k, _)| *k == key) {
                return v.clone();
            }
            find(key).and_then(|d| resolver.effective(d, &stored).1)
        };
        if changes.iter().any(|(k, _)| k.starts_with("sync."))
            && let Err(message) = crate::settings::cross_check(&effective)
        {
            return bad(400, &message);
        }
        for (key, value) in &changes {
            let done = match value {
                Some(v) => self.inner.catalog.setting_set(key, v),
                None => self.inner.catalog.setting_delete(key),
            };
            if let Err(error) = done {
                log::warn!("nzbvfs: ui settings write failed: {error}");
                return bad(503, "settings unavailable");
            }
        }
        let updated: Vec<&str> = changes.iter().map(|(k, _)| *k).collect();
        Response::json(200, &json!({"updated": updated, "restart_required": true}))
    }

    fn sync_enabled(&self) -> bool {
        self.inner.sync_enabled.get().copied().unwrap_or(false)
    }

    fn ui_auth(&self, request: &Request) -> Option<Auth> {
        let key = &self.inner.config.api_key;
        if let Some(given) = request.header("x-api-key")
            && !key.is_empty()
            && constant_eq(given, key)
        {
            return Some(Auth::Header);
        }
        if let Some(given) = cookie_value(request)
            && !key.is_empty()
            && constant_eq(given, &session_token(key))
        {
            return Some(Auth::Cookie);
        }
        None
    }

    /// 401 without a key, 403 for a cookie POST that is not same-origin.
    fn ui_guard(&self, request: &Request) -> Option<Response> {
        match self.ui_auth(request) {
            None => Some(bad(401, "api key required")),
            Some(auth) if !same_origin(request, matches!(auth, Auth::Cookie)) => {
                Some(bad(403, "cross-origin request refused"))
            }
            Some(_) => None,
        }
    }

    /// `POST /api/ui/session`: trade the key (header or `{"key":..}` body) for
    /// the cookie. The key is not echoed.
    fn ui_session(&self, request: &Request) -> Response {
        let key = &self.inner.config.api_key;
        let given = request.header("x-api-key").map(str::to_string).or_else(|| {
            serde_json::from_slice::<Value>(&request.body)
                .ok()
                .and_then(|v| v["key"].as_str().map(str::to_string))
        });
        let ok = given.is_some_and(|g| !key.is_empty() && constant_eq(&g, key));
        if !ok {
            return bad(401, "api key required");
        }
        if !same_origin(request, false) {
            return bad(403, "cross-origin request refused");
        }
        let mut response = Response::json(200, &json!({"ok": true}));
        response.headers.push((
            "Set-Cookie".into(),
            format!(
                "{COOKIE}={}; HttpOnly; SameSite=Strict; Path=/api/ui/",
                session_token(key)
            ),
        ));
        response
    }

    pub(super) async fn ui(&self, request: &Request) -> Response {
        let route = request.path.strip_prefix(PREFIX).unwrap_or("");
        let route = route.trim_end_matches('/');
        let post = request.method.eq_ignore_ascii_case("POST");
        let get = request.method.eq_ignore_ascii_case("GET");
        let delete = request.method.eq_ignore_ascii_case("DELETE");
        let parts: Vec<&str> = route.split('/').collect();
        match (parts.as_slice(), get, post) {
            (["status"], true, _) => self.ui_status().await,
            (["streams"], true, _) => self.ui_streams(),
            (["queue"], true, _) => self.ui_queue(request),
            (["attention"], true, _) => Response::json(200, &Value::Array(self.attention())),
            (["library"], true, _) => self.ui_library(request),
            (["sync"], true, _) if self.sync_enabled() => Response::json(200, &self.sync_json()),
            // The import routes are sync routes: off, they fall through to 404.
            (["sync", "import"], true, _) if self.sync_enabled() => self.sync_import_progress(),
            (["sync", "import"], _, true) if self.sync_enabled() => {
                if let Some(refused) = self.ui_guard(request) {
                    return refused;
                }
                self.sync_import_start(request).await
            }
            (["sync", "import", "mirror", arr, id], _, _) if delete && self.sync_enabled() => {
                if let Some(refused) = self.ui_guard(request) {
                    return refused;
                }
                self.sync_import_remove(arr, id)
            }
            (["settings"], true, _) => Response::json(200, &Value::Array(self.settings_list())),
            (["settings"], _, true) => {
                if let Some(refused) = self.ui_guard(request) {
                    return refused;
                }
                self.ui_settings_write(request)
            }
            (["session"], _, true) => self.ui_session(request),
            (["setup", "check"], true, _) => self.ui_setup_check().await,
            (["setup", "provider-test"], _, true) => {
                if let Some(refused) = self.ui_guard(request) {
                    return refused;
                }
                self.ui_provider_test(request).await
            }
            (["setup", "reveal"], _, true) => {
                if let Some(refused) = self.ui_guard(request) {
                    return refused;
                }
                self.ui_reveal(request)
            }
            (["setup", "provider-test" | "reveal"], _, false) => bad(405, "use POST"),
            (["library", id, "recheck"], _, true) => {
                if let Some(refused) = self.ui_guard(request) {
                    return refused;
                }
                self.ui_recheck(id)
            }
            (["intake", action @ ("pause" | "resume")], _, true) => {
                if let Some(refused) = self.ui_guard(request) {
                    return refused;
                }
                self.set_paused(*action == "pause");
                Response::json(200, &self.intake_object())
            }
            (["library", _, "recheck"] | ["intake", "pause" | "resume"], _, false) => {
                bad(405, "use POST")
            }
            _ => not_found(),
        }
    }

    /// Remember that a client presented the right key (the Setup page's
    /// "connected" confirmation). Only the time and a cleaned `User-Agent`.
    pub(super) fn note_arr_call(&self, request: &Request) {
        let client: String = request
            .header("user-agent")
            .unwrap_or("")
            .chars()
            .filter(|c| !c.is_control())
            .take(60)
            .collect();
        if let Ok(mut seen) = self.inner.arr_seen.lock() {
            *seen = Some((unix_now(), client));
        }
    }

    /// Override the provider-test deadline (default 10 s).
    pub fn with_provider_test_timeout(self, timeout: Duration) -> Self {
        let _ = self.inner.provider_test_timeout.set(timeout);
        self
    }

    /// The provider as the settings describe it, each value through the
    /// settings validators. The error names a key, never a value.
    fn provider_config(&self) -> Result<(String, u16, String, String, Option<bool>), String> {
        use crate::settings::{find, validate};
        let resolver = self.resolver();
        let stored = self.inner.catalog.settings_all().unwrap_or_default();
        let get = |key: &str| -> Result<Option<String>, String> {
            let Some(def) = find(key) else {
                return Ok(None);
            };
            match resolver.effective(def, &stored).1 {
                Some(raw) if !raw.trim().is_empty() => validate(def, &raw).map(Some),
                _ => Ok(None),
            }
        };
        let host = get("provider.host")?.ok_or("provider.host is not set")?;
        let ssl = get("provider.ssl")?.map(|v| v == "true");
        let port = match get("provider.port")? {
            Some(port) => port
                .parse::<u16>()
                .map_err(|_| "provider.port: not a port")?,
            None if ssl == Some(false) => 119,
            None => 563,
        };
        Ok((
            host,
            port,
            get("provider.username")?.unwrap_or_default(),
            get("provider.password")?.unwrap_or_default(),
            ssl,
        ))
    }

    /// `POST /api/ui/setup/provider-test`: connect and log in to the
    /// configured provider. Rate-limited (one per 5 s) and bounded by a
    /// deadline; the answer is fixed wording, never the server's text or a
    /// credential.
    async fn ui_provider_test(&self, request: &Request) -> Response {
        const MIN_GAP: Duration = Duration::from_secs(5);
        let gap_response = || {
            let mut response = bad(429, "provider test is rate-limited; wait a few seconds");
            response.headers.push(("Retry-After".into(), "5".into()));
            response
        };
        let recently =
            |started: &Option<Instant>| matches!(started, Some(last) if last.elapsed() < MIN_GAP);
        if recently(
            &self
                .inner
                .provider_test_started
                .lock()
                .unwrap_or_else(|e| e.into_inner()),
        ) {
            return gap_response();
        }
        let (host, port, user, pass, ssl) = match self.provider_config() {
            Ok(config) => config,
            Err(message) => return bad(400, &message),
        };
        // Only a test that will really run uses up the window, so a 400 does not.
        {
            let mut started = self
                .inner
                .provider_test_started
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            if recently(&started) {
                return gap_response();
            }
            *started = Some(Instant::now());
        }
        // `check_provider` bounds connect, TLS and login with atlas'
        // DEFAULT_TIMEOUT (30 s per step), so a timed-out blocking thread ends
        // by itself rather than running on.
        let deadline = self
            .inner
            .provider_test_timeout
            .get()
            .copied()
            .unwrap_or(Duration::from_secs(10));
        let job = tokio::task::spawn_blocking(move || {
            nzbvfs_article::check_provider(&host, port, &user, &pass, ssl)
        });
        let (ok, code, message) = match tokio::time::timeout(deadline, job).await {
            Ok(Ok(Ok(()))) => (true, "ok", "connected and signed in".to_string()),
            Ok(Ok(Err(error))) => {
                let code = match error {
                    nzbvfs_article::ProviderCheckError::Auth => "auth",
                    nzbvfs_article::ProviderCheckError::Connect => "connect",
                    nzbvfs_article::ProviderCheckError::Protocol => "protocol",
                    nzbvfs_article::ProviderCheckError::Timeout => "timeout",
                };
                (false, code, error.message().to_string())
            }
            Ok(Err(_)) => (false, "protocol", "the check failed".to_string()),
            Err(_) => (
                false,
                "timeout",
                nzbvfs_article::ProviderCheckError::Timeout
                    .message()
                    .to_string(),
            ),
        };
        if let Ok(mut last) = self.inner.provider_test_result.lock() {
            *last = Some((unix_now(), ok, message.clone()));
        }
        if request.header("hx-request").is_some() {
            return self.provider_test_html(ok, &message);
        }
        Response::json(200, &json!({"ok": ok, "code": code, "message": message}))
    }

    /// `POST /api/ui/setup/reveal`: the SAB URL and API key for Sonarr and
    /// Radarr. Needs the key, so it is the only place the key is returned.
    fn ui_reveal(&self, request: &Request) -> Response {
        let url = self.sab_url(request);
        let key = &self.inner.config.api_key;
        if request.header("hx-request").is_some() {
            return self.reveal_html(&url, key);
        }
        let mut response = Response::json(200, &json!({"sab_url": url, "api_key": key}));
        response
            .headers
            .push(("Cache-Control".into(), "no-store".into()));
        response
    }

    /// The URL a client on the same network reaches this service at, from
    /// the `Host` header the browser used.
    fn sab_url(&self, request: &Request) -> String {
        let host: String = request
            .header("host")
            .unwrap_or("localhost")
            .chars()
            .filter(|c| c.is_ascii_alphanumeric() || matches!(c, '.' | '-' | ':' | '[' | ']'))
            .collect();
        format!("http://{host}")
    }

    /// `GET /api/ui/setup/check`: mount, provider test and whether an *arr
    /// has connected. Open read; no secret.
    pub(super) async fn ui_setup_check(&self) -> Response {
        let mounted = self.mount_is_live().await;
        let tested = self
            .inner
            .provider_test_result
            .lock()
            .ok()
            .and_then(|last| last.clone());
        let seen = self
            .inner
            .arr_seen
            .lock()
            .ok()
            .and_then(|seen| seen.clone());
        Response::json(
            200,
            &json!({
                "mount": {
                    "state": if mounted { "mounted" } else { "unmounted" },
                    "path": self.inner.config.mount_path.display().to_string(),
                },
                "provider": {
                    "configured": self.provider_config().is_ok(),
                    "tested_at": tested.as_ref().map(|t| t.0),
                    "ok": tested.as_ref().map(|t| t.1),
                    "message": tested.as_ref().map(|t| t.2.clone()),
                },
                "arr": {
                    "connected": seen.is_some(),
                    "last_seen": seen.as_ref().map(|s| s.0),
                    "client": seen.as_ref().map(|s| s.1.clone()),
                },
            }),
        )
    }

    fn pending_jobs(&self) -> usize {
        self.groups()
            .values()
            .filter(|rows| rows.iter().any(|row| row.state == State::Pending))
            .count()
    }

    fn intake_object(&self) -> Value {
        let paused = self.inner.paused.load(Ordering::Relaxed);
        json!({
            "state": if paused { "paused" } else { "running" },
            "active": self.inner.counters.intake_active.load(Ordering::Relaxed),
            "pending": self.pending_jobs(),
        })
    }

    pub(super) async fn ui_status(&self) -> Response {
        let mounted = self.mount_is_live().await;
        let slots = nzbvfs_article::telemetry::global().provider_slots_snapshot();
        let in_use: usize = slots.iter().map(|(_, _, used)| used).sum();
        let max: usize = slots.iter().map(|(_, cap, _)| cap).sum();
        let providers: Vec<Value> = slots
            .iter()
            .map(|(name, cap, used)| json!({"name": name, "connections_in_use": used, "connections_max": cap}))
            .collect();
        Response::json(
            200,
            &json!({
                "mount": {
                    "state": if mounted { "mounted" } else { "unmounted" },
                    "path": self.inner.config.mount_path.display().to_string(),
                },
                "provider": {
                    "state": self.inner.config.pool.state,
                    "servers": self.inner.config.pool.servers,
                    "connections_in_use": in_use,
                    "connections_max": max,
                    "last_error": null,
                    "providers": providers,
                },
                "intake": self.intake_object(),
                "sync": {"enabled": self.sync_enabled(), "step": if self.sync_enabled() { self.sync_json()["step"].clone() } else { Value::Null }},
                "attention_count": self.attention().len(),
            }),
        )
    }

    pub(super) fn ui_streams(&self) -> Response {
        let rows = nzbvfs_article::viewer::streams().snapshot(Instant::now());
        let list: Vec<Value> = rows
            .into_iter()
            .map(|row| {
                let name = client_name(row.meta.pid);
                // Per-stream buffer level and connections are not tracked by
                // the engine (the NNTP mux is shared); null says "unknown".
                json!({
                    "id": row.id,
                    "title": row.meta.title,
                    "path": row.meta.path,
                    "client": {"pid": row.meta.pid, "uid": row.meta.uid, "name": name},
                    "speed_bps": row.speed_bps,
                    "bytes_served": row.served_total,
                    "buffer_bytes": null,
                    "buffer_target_bytes": null,
                    "stalled": row.stalled,
                    "retrying": false,
                    "in_flight_reads": row.in_flight,
                    "phase": if row.starting { "starting" } else { "playing" },
                    "connections": null,
                    "started_at": row.meta.started_at,
                })
            })
            .collect();
        Response::json(200, &Value::Array(list))
    }

    pub(super) fn ui_queue(&self, request: &Request) -> Response {
        let wanted = request.param("state").unwrap_or("");
        if !matches!(wanted, "" | "queued" | "active" | "completed" | "failed") {
            return bad(400, "state must be queued, active, completed or failed");
        }
        let paused = self.inner.paused.load(Ordering::Relaxed);
        let running = self
            .inner
            .running
            .lock()
            .map(|set| set.clone())
            .unwrap_or_default();
        let mut jobs = Vec::new();
        for (nzo_id, rows) in self.groups() {
            let pending = rows.iter().any(|row| row.state == State::Pending);
            let failed = rows.iter().all(|row| row.state == State::Failed);
            let (state, stage, result) = if pending {
                if running.contains(&nzo_id) {
                    ("active", "checking", "")
                } else if paused {
                    ("queued", "paused", "")
                } else {
                    ("queued", "queued", "")
                }
            } else if failed {
                ("failed", "done", "failed")
            } else {
                ("completed", "done", "completed")
            };
            if !wanted.is_empty() && wanted != state {
                continue;
            }
            let (name, _) = self.release_of(&rows[0]);
            let reason = rows.iter().find_map(|row| row.error.clone());
            jobs.push(json!({
                "id": nzo_id,
                "name": name,
                "category": rows[0].category.clone().unwrap_or_else(|| "*".into()),
                "state": state,
                "stage": stage,
                "progress": if pending { Value::Null } else { json!(1.0) },
                "result": if result.is_empty() { Value::Null } else { json!(result) },
                "reason": if failed { json!(reason) } else { Value::Null },
                "updated_at": rows.iter().map(|row| row.mtime).max().unwrap_or(0),
            }));
        }
        // Newest first.
        jobs.sort_by(|a, b| b["updated_at"].as_i64().cmp(&a["updated_at"].as_i64()));
        let total = jobs.len();
        let offset = unsigned_param(request, "offset");
        let items: Vec<Value> = jobs
            .into_iter()
            .skip(offset)
            .take(limit_of(request))
            .collect();
        Response::json(200, &json!({"items": items, "total": total}))
    }

    fn library_json(&self, row: &nzbvfs_catalog::LibraryRow) -> Value {
        let health = row.health.as_ref();
        let repair = row
            .nzo_id
            .as_deref()
            .and_then(|nzo| self.inner.engine.repair_state(nzo))
            .map(|state| format!("{state:?}").to_ascii_lowercase());
        json!({
            "id": row.id,
            "path": row.path,
            "size": row.size,
            "health": health.map_or("unchecked", |h| h.state.as_str()),
            "last_audit_at": health.and_then(|h| h.checked_at),
            "repair_state": repair,
        })
    }

    pub(super) fn ui_library(&self, request: &Request) -> Response {
        let health = request.param("health").filter(|value| !value.is_empty());
        if let Some(value) = health
            && HealthState::parse(value).is_none()
        {
            return bad(400, "unknown health state");
        }
        let limit = limit_of(request) as u32;
        let offset = unsigned_param(request, "offset") as u32;
        match self.inner.catalog.library_page(health, limit, offset) {
            Ok((rows, total)) => {
                let items: Vec<Value> = rows.iter().map(|row| self.library_json(row)).collect();
                Response::json(200, &json!({"items": items, "total": total}))
            }
            Err(error) => {
                log::warn!("nzbvfs: ui library query failed: {error}");
                bad(503, "library unavailable")
            }
        }
    }

    fn ui_recheck(&self, id: &str) -> Response {
        let Ok(id) = id.parse::<i64>() else {
            return not_found();
        };
        let nzo = match self.inner.catalog.member_by_id(id) {
            Ok(Some(member)) if member.state == State::Ready => member.sab_nzo_id,
            Ok(_) => None,
            Err(error) => {
                log::warn!("nzbvfs: ui recheck lookup failed: {error}");
                return bad(503, "library unavailable");
            }
        };
        let Some(nzo) = nzo else {
            return not_found();
        };
        self.inner.engine.request_recheck(&nzo);
        Response::json(200, &json!({"queued": true}))
    }

    /// Unplayable or damaged titles, repairs in progress, and jobs stuck.
    pub(super) fn attention(&self) -> Vec<Value> {
        let mut list = Vec::new();
        for state in ["unplayable", "unrecoverable", "suspect", "degraded"] {
            let Ok((rows, _)) = self.inner.catalog.library_page(Some(state), 200, 0) else {
                continue;
            };
            for row in rows {
                let health = row.health.as_ref();
                list.push(json!({
                    "kind": state,
                    "title": row.path,
                    "detail": health.and_then(|h| h.reason.clone()),
                    "since": health.and_then(|h| h.first_bad_at.or(h.checked_at)),
                    "link": format!("/library?id={}", row.id),
                }));
            }
        }
        let now = unix_now();
        for (nzo_id, rows) in self.groups() {
            if self.inner.engine.repair_state(&nzo_id) == Some(RepairState::Repairing) {
                list.push(json!({
                    "kind": "repairing",
                    "title": self.release_of(&rows[0]).0,
                    "detail": null,
                    "since": null,
                    "link": format!("/queue?id={nzo_id}"),
                }));
            }
            if rows.iter().all(|row| row.state == State::Failed) {
                list.push(json!({
                    "kind": "failed",
                    "title": self.release_of(&rows[0]).0,
                    "detail": rows.iter().find_map(|row| row.error.clone()),
                    "since": rows.iter().map(|row| row.mtime).max(),
                    "link": format!("/queue?id={nzo_id}"),
                }));
            }
            let pending = rows.iter().any(|row| row.state == State::Pending);
            let oldest = rows.iter().map(|row| row.mtime).min().unwrap_or(now);
            if pending && now - oldest > STUCK_AFTER_SECS {
                list.push(json!({
                    "kind": "stuck",
                    "title": self.release_of(&rows[0]).0,
                    "detail": "pending longer than an hour",
                    "since": oldest,
                    "link": format!("/queue?id={nzo_id}"),
                }));
            }
        }
        list
    }
}
