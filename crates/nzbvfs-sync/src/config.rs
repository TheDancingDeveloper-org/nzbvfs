//! Sync master flag and ladder settings (WI-4539, design 4.3).
//!
//! Off means absent: with `NZBVFS_SYNC` off, [`SyncConfig::from_lookup`]
//! reads no other variable, so no arr URL or key is required and a bad value
//! in a sync setting is not even looked at.

use std::fmt;
use std::time::Duration;

/// This build never writes to an arr. Ladder levels 2 to 4 are accepted and
/// checked, but the task stays dry-run until a later item turns this on.
pub const WRITES_IMPLEMENTED: bool = false;

pub const DEFAULT_INTERVAL: Duration = Duration::from_secs(60);
pub const DEFAULT_TAG_DISK: &str = "owner:disk";
pub const DEFAULT_TAG_NZB: &str = "owner:nzb";

/// One arr instance's address. The key stays out of `Debug`.
#[derive(Clone, PartialEq, Eq)]
pub struct InstanceSettings {
    pub base_url: String,
    pub api_key: String,
}

impl fmt::Debug for InstanceSettings {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("InstanceSettings")
            .field("base_url", &self.base_url)
            .field("api_key", &"<redacted>")
            .finish()
    }
}

/// The ladder, each setting separate (design 4.3).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Ladder {
    pub dry_run: bool,
    pub apply: bool,
    pub allow_disk_writes: bool,
    pub swap_to_disk: bool,
    pub swap_to_nzb: bool,
}

impl Ladder {
    /// The ladder step the settings describe: 1 dry-run, 2 apply,
    /// 3 allow disk writes, 4 a swap enabled.
    pub fn level(&self) -> u8 {
        if self.swap_to_disk || self.swap_to_nzb {
            4
        } else if self.allow_disk_writes {
            3
        } else if self.apply {
            2
        } else {
            1
        }
    }
}

/// Validated settings with the flag on.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SyncSettings {
    pub ladder: Ladder,
    pub disk: InstanceSettings,
    pub nzb: InstanceSettings,
    pub interval: Duration,
    pub tag_disk: String,
    pub tag_nzb: String,
}

impl SyncSettings {
    /// Whether this build lets the task write to an arr. Always false for
    /// now, whatever the ladder says.
    pub fn writes_enabled(&self) -> bool {
        WRITES_IMPLEMENTED && self.ladder.apply && !self.ladder.dry_run
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum SyncConfig {
    /// Master flag off: no task, no arr connection, no sync table, no route.
    Off,
    On(Box<SyncSettings>),
}

/// A start-up configuration error. Messages name variables, never values.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ConfigError(pub String);

impl fmt::Display for ConfigError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "sync configuration: {}", self.0)
    }
}
impl std::error::Error for ConfigError {}

fn err<T>(msg: impl Into<String>) -> Result<T, ConfigError> {
    Err(ConfigError(msg.into()))
}

impl SyncConfig {
    pub fn is_on(&self) -> bool {
        matches!(self, SyncConfig::On(_))
    }

    /// Whether any sync HTTP route may be served. None exist with the flag
    /// off.
    pub fn routes_enabled(&self) -> bool {
        self.is_on()
    }

    pub fn from_env() -> Result<Self, ConfigError> {
        Self::from_lookup(|name| std::env::var(name).ok())
    }

    pub fn from_lookup(get: impl Fn(&str) -> Option<String>) -> Result<Self, ConfigError> {
        if !flag(&get, "NZBVFS_SYNC", false)? {
            return Ok(SyncConfig::Off);
        }
        let dry_run = flag(&get, "NZBVFS_SYNC_DRY_RUN", true)?;
        let apply = flag(&get, "NZBVFS_SYNC_APPLY", false)?;
        let allow_disk_writes = flag(&get, "NZBVFS_SYNC_ALLOW_DISK_WRITES", false)?;
        let swap_to_disk = flag(&get, "NZBVFS_SYNC_SWAP_TO_DISK", false)?;
        let swap_to_nzb = flag(&get, "NZBVFS_SYNC_SWAP_TO_NZB", false)?;
        if apply && dry_run {
            return err(
                "NZBVFS_SYNC_APPLY needs NZBVFS_SYNC_DRY_RUN off; dry-run and apply conflict",
            );
        }
        if !apply && !dry_run {
            return err("NZBVFS_SYNC_DRY_RUN is off but NZBVFS_SYNC_APPLY is not on");
        }
        if allow_disk_writes && !apply {
            return err("NZBVFS_SYNC_ALLOW_DISK_WRITES needs NZBVFS_SYNC_APPLY");
        }
        if (swap_to_disk || swap_to_nzb) && !allow_disk_writes {
            return err(
                "NZBVFS_SYNC_SWAP_TO_DISK and NZBVFS_SYNC_SWAP_TO_NZB need NZBVFS_SYNC_ALLOW_DISK_WRITES",
            );
        }

        let disk = instance(&get, "NZBVFS_SYNC_SONARR_DISK")?;
        let nzb = instance(&get, "NZBVFS_SYNC_SONARR_NZB")?;
        let (disk, nzb) = match (disk, nzb) {
            (Some(d), Some(n)) => (d, n),
            (None, None) => {
                return err(
                    "sync is on but no instance is configured; set NZBVFS_SYNC_SONARR_DISK_URL/_API_KEY and NZBVFS_SYNC_SONARR_NZB_URL/_API_KEY",
                );
            }
            (Some(_), None) => {
                return err(
                    "sync is on with only the disk instance; NZBVFS_SYNC_SONARR_NZB_URL and _API_KEY are also required",
                );
            }
            (None, Some(_)) => {
                return err(
                    "sync is on with only the nzb instance; NZBVFS_SYNC_SONARR_DISK_URL and _API_KEY are also required",
                );
            }
        };

        let tag_disk = text(&get, "NZBVFS_SYNC_TAG_DISK", DEFAULT_TAG_DISK);
        let tag_nzb = text(&get, "NZBVFS_SYNC_TAG_NZB", DEFAULT_TAG_NZB);
        if tag_disk == tag_nzb {
            return err("NZBVFS_SYNC_TAG_DISK and NZBVFS_SYNC_TAG_NZB must differ");
        }
        let interval = match get("NZBVFS_SYNC_INTERVAL_SECS").map(|v| v.trim().to_string()) {
            Some(v) if !v.is_empty() => match v.parse::<u64>() {
                Ok(n) if n > 0 => Duration::from_secs(n),
                _ => return err("NZBVFS_SYNC_INTERVAL_SECS must be a whole number above zero"),
            },
            _ => DEFAULT_INTERVAL,
        };

        Ok(SyncConfig::On(Box::new(SyncSettings {
            ladder: Ladder {
                dry_run,
                apply,
                allow_disk_writes,
                swap_to_disk,
                swap_to_nzb,
            },
            disk,
            nzb,
            interval,
            tag_disk,
            tag_nzb,
        })))
    }
}

fn text(get: &impl Fn(&str) -> Option<String>, name: &str, default: &str) -> String {
    get(name)
        .map(|v| v.trim().to_string())
        .filter(|v| !v.is_empty())
        .unwrap_or_else(|| default.to_string())
}

fn flag(
    get: &impl Fn(&str) -> Option<String>,
    name: &str,
    default: bool,
) -> Result<bool, ConfigError> {
    match get(name) {
        None => Ok(default),
        Some(v) => match v.trim().to_ascii_lowercase().as_str() {
            "" => Ok(default),
            "1" | "true" | "on" | "yes" => Ok(true),
            "0" | "false" | "off" | "no" => Ok(false),
            _ => err(format!(
                "{name} must be one of 1/0, true/false, on/off, yes/no"
            )),
        },
    }
}

/// `None` when neither the URL nor the key is set; an error when one is set
/// without the other or the URL is not a plain http(s) URL.
fn instance(
    get: &impl Fn(&str) -> Option<String>,
    prefix: &str,
) -> Result<Option<InstanceSettings>, ConfigError> {
    let url_var = format!("{prefix}_URL");
    let key_var = format!("{prefix}_API_KEY");
    let url = get(&url_var)
        .map(|v| v.trim().to_string())
        .filter(|v| !v.is_empty());
    let key = get(&key_var)
        .map(|v| v.trim().to_string())
        .filter(|v| !v.is_empty());
    match (url, key) {
        (None, None) => Ok(None),
        (Some(_), None) => err(format!("{key_var} is required with {url_var}")),
        (None, Some(_)) => err(format!("{url_var} is required with {key_var}")),
        (Some(url), Some(api_key)) => {
            let rest = url
                .strip_prefix("http://")
                .or_else(|| url.strip_prefix("https://"));
            let Some(rest) = rest else {
                return err(format!("{url_var} must be an http:// or https:// URL"));
            };
            let authority = rest.split('/').next().unwrap_or("");
            if authority.is_empty() {
                return err(format!("{url_var} has no host"));
            }
            if authority.contains('@') {
                return err(format!("{url_var} must not embed credentials"));
            }
            if url.contains('?') || url.contains('#') {
                return err(format!("{url_var} must not carry a query or fragment"));
            }
            Ok(Some(InstanceSettings {
                base_url: url.trim_end_matches('/').to_string(),
                api_key,
            }))
        }
    }
}
