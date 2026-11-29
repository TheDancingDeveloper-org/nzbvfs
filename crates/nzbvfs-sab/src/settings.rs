//! Settings (WI-4552, design `docs/design/gui-2026-11-24.md` §3.5).
//!
//! Every setting has an environment variable and, where the JSON config file
//! has a place for it, a config key. Precedence, highest first: environment,
//! config file, the nzbvfs database (what the GUI writes), the default. A key
//! set by environment or config file is *locked*: the GUI shows it and
//! refuses to change it. The app runs with an empty `settings` table.
//!
//! Secrets are never returned: the API and the page say only whether one is
//! set. A write that leaves a secret blank keeps what is stored.

use std::sync::Arc;

use nzbvfs_catalog::Catalog;
use nzbvfs_catalog::rules::{check_listen, check_path, check_url, normalize_complete_dir};
use serde_json::Value;

/// How a value is validated on write.
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Kind {
    Text,
    Flag,
    /// A whole number in `0..=max`.
    Number(u64),
}

/// One setting: where it can come from and how it is shown.
pub struct SettingDef {
    pub key: &'static str,
    pub group: &'static str,
    pub label: &'static str,
    pub env: &'static str,
    /// Dotted path into the JSON config file; a number indexes an array.
    pub config: &'static str,
    pub secret: bool,
    pub kind: Kind,
}

const fn def(
    key: &'static str,
    group: &'static str,
    label: &'static str,
    env: &'static str,
    config: &'static str,
    secret: bool,
    kind: Kind,
) -> SettingDef {
    SettingDef {
        key,
        group,
        label,
        env,
        config,
        secret,
        kind,
    }
}

/// The groups the Settings page shows, in order.
pub const GROUPS: [&str; 5] = ["Provider", "Mount", "SAB API", "Intake", "Sync"];

use Kind::{Flag, Number, Text};

/// Every setting. One entry per line, so two changes adding settings merge.
pub const SETTINGS: &[SettingDef] = &[
    def(
        "provider.host",
        "Provider",
        "Host",
        "NZBVFS_PROVIDER_HOST",
        "usenet.servers.0.host",
        false,
        Text,
    ),
    def(
        "provider.port",
        "Provider",
        "Port",
        "NZBVFS_PROVIDER_PORT",
        "usenet.servers.0.port",
        false,
        Number(65535),
    ),
    def(
        "provider.username",
        "Provider",
        "Username",
        "NZBVFS_PROVIDER_USERNAME",
        "usenet.servers.0.username",
        false,
        Text,
    ),
    def(
        "provider.password",
        "Provider",
        "Password",
        "NZBVFS_PROVIDER_PASSWORD",
        "usenet.servers.0.password",
        true,
        Text,
    ),
    def(
        "provider.ssl",
        "Provider",
        "TLS",
        "NZBVFS_PROVIDER_SSL",
        "usenet.servers.0.ssl",
        false,
        Flag,
    ),
    def(
        "provider.connections",
        "Provider",
        "Connections",
        "NZBVFS_PROVIDER_CONNECTIONS",
        "usenet.servers.0.connections",
        false,
        Number(1000),
    ),
    def(
        "mount.path",
        "Mount",
        "Mount point",
        "NZBVFS_MOUNT",
        "fuse.mountpoint",
        false,
        Text,
    ),
    def(
        "mount.complete_dir",
        "Mount",
        "Complete directory",
        "NZBVFS_COMPLETE_DIR",
        "fuse.complete_dir",
        false,
        Text,
    ),
    def(
        "sab.api_key",
        "SAB API",
        "API key",
        "NZBVFS_API_KEY",
        "sab.api_key",
        true,
        Text,
    ),
    def(
        "sab.listen",
        "SAB API",
        "Listen address",
        "NZBVFS_LISTEN",
        "sab.listen",
        false,
        Text,
    ),
    def(
        "sab.categories",
        "SAB API",
        "Categories",
        "NZBVFS_CATEGORIES",
        "sab.categories",
        false,
        Text,
    ),
    def(
        "intake.concurrency",
        "Intake",
        "STATs in flight",
        "NZBVFS_INTAKE_CONCURRENCY",
        "intake.concurrency",
        false,
        Number(10000),
    ),
    def(
        "sync.enabled",
        "Sync",
        "Sync enabled",
        "NZBVFS_SYNC",
        "sync.enabled",
        false,
        Flag,
    ),
    def(
        "sync.dry_run",
        "Sync",
        "Dry run",
        "NZBVFS_SYNC_DRY_RUN",
        "sync.dry_run",
        false,
        Flag,
    ),
    def(
        "sync.interval_secs",
        "Sync",
        "Interval (seconds)",
        "NZBVFS_SYNC_INTERVAL_SECS",
        "sync.interval_secs",
        false,
        Number(86400),
    ),
    def(
        "sync.disk_url",
        "Sync",
        "Sonarr (disk) URL",
        "NZBVFS_SYNC_SONARR_DISK_URL",
        "sync.sonarr_disk.url",
        false,
        Text,
    ),
    def(
        "sync.disk_api_key",
        "Sync",
        "Sonarr (disk) API key",
        "NZBVFS_SYNC_SONARR_DISK_API_KEY",
        "sync.sonarr_disk.api_key",
        true,
        Text,
    ),
    def(
        "sync.nzb_url",
        "Sync",
        "Sonarr (nzb) URL",
        "NZBVFS_SYNC_SONARR_NZB_URL",
        "sync.sonarr_nzb.url",
        false,
        Text,
    ),
    def(
        "sync.nzb_api_key",
        "Sync",
        "Sonarr (nzb) API key",
        "NZBVFS_SYNC_SONARR_NZB_API_KEY",
        "sync.sonarr_nzb.api_key",
        true,
        Text,
    ),
    def(
        "sync.import_search_cap_sonarr",
        "Sync",
        "Import searches per day (Sonarr)",
        "NZBVFS_SYNC_IMPORT_SEARCH_CAP_SONARR",
        "sync.import_search_cap_sonarr",
        false,
        Number(10000),
    ),
    def(
        "sync.import_search_cap_radarr",
        "Sync",
        "Import searches per day (Radarr)",
        "NZBVFS_SYNC_IMPORT_SEARCH_CAP_RADARR",
        "sync.import_search_cap_radarr",
        false,
        Number(10000),
    ),
    def(
        "sync.import_follow_new",
        "Sync",
        "Follow new titles on disk",
        "NZBVFS_SYNC_IMPORT_FOLLOW_NEW",
        "sync.import_follow_new",
        false,
        Flag,
    ),
];

pub fn find(key: &str) -> Option<&'static SettingDef> {
    SETTINGS.iter().find(|d| d.key == key)
}

/// Where a setting's effective value comes from.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Source {
    Env,
    Config,
    Database,
    Unset,
}

impl Source {
    pub fn as_str(self) -> &'static str {
        match self {
            Source::Env => "environment",
            Source::Config => "config file",
            Source::Database => "database",
            Source::Unset => "unset",
        }
    }
    pub fn locked(self) -> bool {
        matches!(self, Source::Env | Source::Config)
    }
}

type EnvFn = dyn Fn(&str) -> Option<String> + Send + Sync;

/// Reads the layers above the database: environment and the config file.
#[derive(Clone)]
pub struct SettingsResolver {
    env: Arc<EnvFn>,
    file: Arc<Value>,
}

impl SettingsResolver {
    /// The process environment plus the parsed config file (`Null` if none).
    pub fn new(file: Value) -> Self {
        Self {
            env: Arc::new(|name| std::env::var(name).ok()),
            file: Arc::new(file),
        }
    }

    /// Replace the environment lookup (tests).
    pub fn with_env(
        mut self,
        env: impl Fn(&str) -> Option<String> + Send + Sync + 'static,
    ) -> Self {
        self.env = Arc::new(env);
        self
    }

    fn file_value(&self, path: &str) -> Option<String> {
        let mut node: &Value = &self.file;
        for part in path.split('.') {
            node = match part.parse::<usize>() {
                Ok(index) => node.get(index)?,
                Err(_) => node.get(part)?,
            };
        }
        match node {
            Value::String(s) => Some(s.clone()),
            Value::Bool(b) => Some(b.to_string()),
            Value::Number(n) => Some(n.to_string()),
            Value::Array(items) => {
                let parts: Vec<String> = items
                    .iter()
                    .filter_map(|v| v.as_str().map(str::to_string))
                    .collect();
                (!parts.is_empty()).then(|| parts.join(","))
            }
            _ => None,
        }
    }

    /// The value and source from the layers that lock a key.
    pub fn locked(&self, def: &SettingDef) -> Option<(Source, String)> {
        if let Some(value) = (self.env)(def.env).filter(|v| !v.trim().is_empty()) {
            return Some((Source::Env, value));
        }
        self.file_value(def.config)
            .filter(|v| !v.trim().is_empty())
            .map(|v| (Source::Config, v))
    }

    /// The effective value and its source: environment, config file, then
    /// the database `stored` rows.
    pub fn effective(
        &self,
        def: &SettingDef,
        stored: &[(String, String)],
    ) -> (Source, Option<String>) {
        if let Some((source, value)) = self.locked(def) {
            return (source, Some(value));
        }
        match stored.iter().find(|(k, _)| k == def.key) {
            Some((_, value)) => (Source::Database, Some(value.clone())),
            None => (Source::Unset, None),
        }
    }

    /// The effective value for start-up code: environment, config, database.
    /// A database value that fails the write rules (it was stored by an
    /// older build or edited by hand) is logged and ignored, so the service
    /// still starts and the GUI can fix it. Environment and config values are
    /// returned as given: an error there still fails start-up.
    pub fn value(&self, catalog: &Catalog, key: &str) -> Option<String> {
        let def = find(key)?;
        let stored = catalog.settings_all().unwrap_or_default();
        self.checked(def, &stored)
    }

    fn checked(&self, def: &SettingDef, stored: &[(String, String)]) -> Option<String> {
        let (source, value) = self.effective(def, stored);
        let value = value?;
        if source != Source::Database {
            return Some(value);
        }
        let result = validate(def, &value).and_then(|clean| {
            if def.key == "sync.enabled" && clean == "true" {
                cross_check(&|k| find(k).and_then(|d| self.checked_no_cross(d, stored)))?;
            }
            Ok(())
        });
        match result {
            Ok(()) => Some(value),
            Err(message) => {
                log::warn!("nzbvfs: ignoring stored setting: {message}");
                None
            }
        }
    }

    fn checked_no_cross(&self, def: &SettingDef, stored: &[(String, String)]) -> Option<String> {
        let (source, value) = self.effective(def, stored);
        let value = value?;
        if source == Source::Database && validate(def, &value).is_err() {
            return None;
        }
        Some(value)
    }
}

/// Sync on needs both arr instances (URL and key each). `get` returns the
/// effective value of a setting key.
pub fn cross_check(get: &dyn Fn(&str) -> Option<String>) -> Result<(), String> {
    let on = get("sync.enabled").is_some_and(|v| matches!(v.trim(), "true" | "1" | "on" | "yes"));
    if !on {
        return Ok(());
    }
    let set = |k: &str| get(k).is_some_and(|v| !v.trim().is_empty());
    let missing: Vec<&str> = [
        "sync.disk_url",
        "sync.disk_api_key",
        "sync.nzb_url",
        "sync.nzb_api_key",
    ]
    .into_iter()
    .filter(|k| !set(k))
    .collect();
    if missing.is_empty() {
        Ok(())
    } else {
        Err(format!(
            "sync.enabled: also set {} first",
            missing.join(", ")
        ))
    }
}

/// Check a value a user typed. Returns the cleaned value.
pub fn validate(def: &SettingDef, raw: &str) -> Result<String, String> {
    let value = raw.trim();
    if value.len() > 1024 || value.chars().any(char::is_control) {
        return Err(format!("{}: not a valid value", def.key));
    }
    match def.kind {
        Kind::Text => {
            match def.key {
                "mount.path" => check_path(def.key, value)?,
                "mount.complete_dir" => {
                    return normalize_complete_dir(def.key, value);
                }
                "sync.disk_url" | "sync.nzb_url" => check_url(def.key, value)?,
                "sab.listen" => check_listen(def.key, value)?,
                _ => {}
            }
            Ok(value.to_string())
        }
        Kind::Flag => match value.to_ascii_lowercase().as_str() {
            "1" | "true" | "on" | "yes" => Ok("true".into()),
            "0" | "false" | "off" | "no" => Ok("false".into()),
            _ => Err(format!("{}: must be on or off", def.key)),
        },
        Kind::Number(max) => {
            let min = u64::from(matches!(
                def.key,
                "provider.port"
                    | "provider.connections"
                    | "intake.concurrency"
                    | "sync.interval_secs"
            ));
            match value.parse::<u64>() {
                Ok(n) if (min..=max).contains(&n) => Ok(n.to_string()),
                _ => Err(format!(
                    "{}: must be a whole number from {min} to {max}",
                    def.key
                )),
            }
        }
    }
}
