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
pub const DEFAULT_TAG_DISK: &str = "owner-disk";
pub const DEFAULT_TAG_NZB: &str = "owner-nzb";
/// Library-import searches started per UTC day, per nzb arr (WI-4944, L4).
pub const DEFAULT_IMPORT_SEARCH_CAP: u32 = 25;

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
    /// Disk swaps (and fail backs) started per UTC day, per direction.
    pub max_swaps_per_day: u32,
    pub disk_root_folder: Option<String>,
    pub disk_quality_profile_id: Option<i64>,
    /// Failed grabs after which an episode fails back to disk; 0 turns it off.
    pub fallback_failures: u32,
    /// Hours without a new release after a failure; 0 turns it off.
    pub fallback_no_release_hours: u32,
    /// Where the library is mounted, the path form Sonarr knows. Needed when
    /// swap to disk is on.
    pub mount_path: Option<String>,
    /// Disk-to-Usenet probes started per UTC day.
    pub probes_per_day: u32,
    /// Where sonarr-nzb puts a series the probe adds. Needed when swap to
    /// Usenet is on.
    pub nzb_root_folder: Option<String>,
    pub nzb_quality_profile_id: Option<i64>,
    /// Refuse the disk delete when sonarr-disk has no recycle bin.
    pub require_recycle_bin: bool,
    /// Mirror-set searches started per UTC day on the nzb Sonarr.
    pub import_search_cap_sonarr: u32,
    /// Mirror-set searches started per UTC day on the nzb Radarr.
    pub import_search_cap_radarr: u32,
    /// Each apply cycle plans and adds disk series not yet mirrored (WI-4945,
    /// L3). Off by default: no import call is made.
    pub import_follow_new: bool,
    /// The disk Radarr, for the movie import. Optional: the movie import is
    /// off without it.
    pub radarr_disk: Option<InstanceSettings>,
    /// The nzb Radarr, for the movie import. Optional, as `radarr_disk`.
    pub radarr_nzb: Option<InstanceSettings>,
    /// Where nzb Radarr puts a movie the import adds (WI-4954). Needed for a
    /// movie import.
    pub nzb_movie_root_folder: Option<String>,
}

impl SyncSettings {
    /// Whether the disk-to-Usenet task runs: the ladder is at "apply" and
    /// "allow disk writes" and the swap-to-Usenet step is on.
    pub fn swap_to_nzb_active(&self) -> bool {
        let l = &self.ladder;
        l.apply && !l.dry_run && l.allow_disk_writes && l.swap_to_nzb
    }

    /// Whether the swap-to-disk task runs: the ladder is at "apply" and
    /// "allow disk writes" and the swap-to-disk step is on. Anything less and
    /// no write reaches the disk instance.
    pub fn swap_to_disk_active(&self) -> bool {
        let l = &self.ladder;
        l.apply && !l.dry_run && l.allow_disk_writes && l.swap_to_disk
    }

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

        let count = |name: &str, default: u32| -> Result<u32, ConfigError> {
            match get(name).map(|v| v.trim().to_string()) {
                Some(v) if !v.is_empty() => v
                    .parse::<u32>()
                    .or_else(|_| err(format!("{name} must be a whole number, zero or more"))),
                _ => Ok(default),
            }
        };
        let max_swaps_per_day = count("NZBVFS_SYNC_MAX_SWAPS_PER_DAY", 20)?;
        let fallback_failures = count("NZBVFS_SYNC_FALLBACK_FAILURES", 2)?;
        let fallback_no_release_hours = count("NZBVFS_SYNC_FALLBACK_NO_RELEASE_HOURS", 24)?;
        let disk_quality_profile_id =
            match get("NZBVFS_SYNC_DISK_QUALITY_PROFILE_ID").map(|v| v.trim().to_string()) {
                Some(v) if !v.is_empty() => Some(v.parse::<i64>().or_else(|_| {
                    err("NZBVFS_SYNC_DISK_QUALITY_PROFILE_ID must be a whole number")
                })?),
                _ => None,
            };
        let opt = |name: &str| {
            get(name)
                .map(|v| v.trim().to_string())
                .filter(|v| !v.is_empty())
        };
        let probes_per_day = count("NZBVFS_SYNC_PROBES_PER_DAY", 3)?;
        let require_recycle_bin = flag(&get, "NZBVFS_SYNC_REQUIRE_RECYCLE_BIN", true)?;
        let nzb_quality_profile_id =
            match get("NZBVFS_SYNC_NZB_QUALITY_PROFILE_ID").map(|v| v.trim().to_string()) {
                Some(v) if !v.is_empty() => Some(v.parse::<i64>().or_else(|_| {
                    err("NZBVFS_SYNC_NZB_QUALITY_PROFILE_ID must be a whole number")
                })?),
                _ => None,
            };
        let nzb_root_folder = opt("NZBVFS_SYNC_NZB_ROOT_FOLDER");
        let import_search_cap_sonarr = count(
            "NZBVFS_SYNC_IMPORT_SEARCH_CAP_SONARR",
            DEFAULT_IMPORT_SEARCH_CAP,
        )?;
        let import_search_cap_radarr = count(
            "NZBVFS_SYNC_IMPORT_SEARCH_CAP_RADARR",
            DEFAULT_IMPORT_SEARCH_CAP,
        )?;
        let import_follow_new = flag(&get, "NZBVFS_SYNC_IMPORT_FOLLOW_NEW", false)?;
        let radarr_disk = instance(&get, "NZBVFS_SYNC_RADARR_DISK")?;
        let radarr_nzb = instance(&get, "NZBVFS_SYNC_RADARR_NZB")?;

        Ok(SyncConfig::On(Box::new(SyncSettings {
            radarr_disk,
            radarr_nzb,
            nzb_movie_root_folder: opt("NZBVFS_SYNC_NZB_MOVIE_ROOT_FOLDER"),
            import_follow_new,
            import_search_cap_sonarr,
            import_search_cap_radarr,
            max_swaps_per_day,
            disk_root_folder: opt("NZBVFS_SYNC_DISK_ROOT_FOLDER"),
            disk_quality_profile_id,
            fallback_failures,
            fallback_no_release_hours,
            mount_path: opt("NZBVFS_SYNC_MOUNT_PATH"),
            probes_per_day,
            nzb_root_folder,
            nzb_quality_profile_id,
            require_recycle_bin,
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
            nzbvfs_catalog::rules::check_url(&url_var, &url).map_err(ConfigError)?;
            Ok(Some(InstanceSettings {
                base_url: url.trim_end_matches('/').to_string(),
                api_key,
            }))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A valid sync-on environment; `extra` is added on top.
    fn env(extra: &[(&str, &str)]) -> impl Fn(&str) -> Option<String> {
        let mut map: std::collections::HashMap<String, String> = [
            ("NZBVFS_SYNC", "1"),
            ("NZBVFS_SYNC_DRY_RUN", "0"),
            ("NZBVFS_SYNC_APPLY", "1"),
            ("NZBVFS_SYNC_SONARR_DISK_URL", "http://127.0.0.1:8989"),
            ("NZBVFS_SYNC_SONARR_DISK_API_KEY", "disk-key"),
            ("NZBVFS_SYNC_SONARR_NZB_URL", "http://127.0.0.1:8990"),
            ("NZBVFS_SYNC_SONARR_NZB_API_KEY", "nzb-key"),
        ]
        .into_iter()
        .map(|(k, v)| (k.to_string(), v.to_string()))
        .collect();
        for (k, v) in extra {
            map.insert(k.to_string(), v.to_string());
        }
        move |name: &str| map.get(name).cloned()
    }

    fn follow_new(extra: &[(&str, &str)]) -> bool {
        match SyncConfig::from_lookup(env(extra)).expect("valid config") {
            SyncConfig::On(s) => s.import_follow_new,
            SyncConfig::Off => panic!("sync is on"),
        }
    }

    #[test]
    fn import_follow_new_defaults_off() {
        assert!(!follow_new(&[]));
    }

    #[test]
    fn import_follow_new_turns_on_and_rejects_bad_values() {
        assert!(follow_new(&[("NZBVFS_SYNC_IMPORT_FOLLOW_NEW", "1")]));
        let bad = SyncConfig::from_lookup(env(&[("NZBVFS_SYNC_IMPORT_FOLLOW_NEW", "maybe")]));
        assert!(bad.is_err());
    }

    #[test]
    fn radarr_and_movie_root_default_off() {
        let SyncConfig::On(s) = SyncConfig::from_lookup(env(&[])).expect("valid") else {
            panic!("sync is on");
        };
        assert!(s.radarr_disk.is_none());
        assert!(s.radarr_nzb.is_none());
        assert!(s.nzb_movie_root_folder.is_none());
    }

    #[test]
    fn radarr_instances_and_movie_root_parse_when_set() {
        let SyncConfig::On(s) = SyncConfig::from_lookup(env(&[
            ("NZBVFS_SYNC_RADARR_DISK_URL", "http://127.0.0.1:7878"),
            ("NZBVFS_SYNC_RADARR_DISK_API_KEY", "disk-key"),
            ("NZBVFS_SYNC_RADARR_NZB_URL", "http://127.0.0.1:7879"),
            ("NZBVFS_SYNC_RADARR_NZB_API_KEY", "nzb-key"),
            ("NZBVFS_SYNC_NZB_MOVIE_ROOT_FOLDER", "/movies"),
        ]))
        .expect("valid") else {
            panic!("sync is on");
        };
        assert_eq!(
            s.radarr_nzb.map(|i| i.base_url),
            Some("http://127.0.0.1:7879".to_string())
        );
        assert!(s.radarr_disk.is_some());
        assert_eq!(s.nzb_movie_root_folder.as_deref(), Some("/movies"));
    }
}
