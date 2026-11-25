//! Prowlarr settings (WI-4580, via the G2b settings store, WI-4552).
//!
//! The catalogue stores GUI-written key/value pairs and leaves precedence to
//! the caller, so this module takes the stored pairs (`settings_all()`) and an
//! env lookup, and the environment wins. The crate does not depend on the
//! catalogue.

use crate::error::{IndexerError, Secret};
use std::collections::HashMap;

pub const KEY_URL: &str = "indexer.prowlarr.url";
pub const KEY_API_KEY: &str = "indexer.prowlarr.api_key";
pub const KEY_HITS: &str = "indexer.budget.hits_per_day";
pub const KEY_GRABS: &str = "indexer.budget.grabs_per_day";
pub const KEY_BACKOFF: &str = "indexer.budget.backoff_secs";
/// Per-indexer overrides: `indexer.budget.<id>.hits_per_day` / `.grabs_per_day`.
pub const KEY_PREFIX_BUDGET: &str = "indexer.budget.";

pub const ENV_URL: &str = "NZBVFS_PROWLARR_URL";
pub const ENV_API_KEY: &str = "NZBVFS_PROWLARR_API_KEY";
pub const ENV_HITS: &str = "NZBVFS_INDEXER_HITS_PER_DAY";
pub const ENV_GRABS: &str = "NZBVFS_INDEXER_GRABS_PER_DAY";
pub const ENV_BACKOFF: &str = "NZBVFS_INDEXER_BACKOFF_SECS";

/// Conservative defaults: most Usenet indexers allow far more, but a free
/// account often allows only a handful of grabs.
pub const DEFAULT_HITS_PER_DAY: u32 = 30;
pub const DEFAULT_GRABS_PER_DAY: u32 = 10;
pub const DEFAULT_BACKOFF_SECS: u64 = 3600;
/// A `Retry-After` larger than this is clamped.
pub const MAX_BACKOFF_SECS: u64 = 86_400;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BudgetLimits {
    pub hits_per_day: u32,
    pub grabs_per_day: u32,
    /// Back-off when a 429 or limit reply names no delay.
    pub backoff_secs: u64,
    /// indexer id -> (hits override, grabs override)
    pub per_indexer: HashMap<i64, (Option<u32>, Option<u32>)>,
}

impl Default for BudgetLimits {
    fn default() -> Self {
        Self {
            hits_per_day: DEFAULT_HITS_PER_DAY,
            grabs_per_day: DEFAULT_GRABS_PER_DAY,
            backoff_secs: DEFAULT_BACKOFF_SECS,
            per_indexer: HashMap::new(),
        }
    }
}

impl BudgetLimits {
    pub fn hits_for(&self, id: i64) -> u32 {
        self.per_indexer
            .get(&id)
            .and_then(|p| p.0)
            .unwrap_or(self.hits_per_day)
    }
    pub fn grabs_for(&self, id: i64) -> u32 {
        self.per_indexer
            .get(&id)
            .and_then(|p| p.1)
            .unwrap_or(self.grabs_per_day)
    }
}

#[derive(Clone)]
pub struct ProwlarrSettings {
    pub url: String,
    pub api_key: Secret,
    pub budget: BudgetLimits,
}

impl std::fmt::Debug for ProwlarrSettings {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ProwlarrSettings")
            .field("url", &self.url)
            .field("api_key", &self.api_key)
            .field("budget", &self.budget)
            .finish()
    }
}

/// What the status API may show: whether a key is set, never the key.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SettingsStatus {
    pub url: String,
    pub api_key_set: bool,
    pub budget: BudgetLimits,
}

impl ProwlarrSettings {
    pub fn status(&self) -> SettingsStatus {
        SettingsStatus {
            url: self.url.clone(),
            api_key_set: !self.api_key.is_empty(),
            budget: self.budget.clone(),
        }
    }

    /// Resolve from the process environment and the stored settings.
    pub fn from_env(stored: &[(String, String)]) -> Result<Option<Self>, IndexerError> {
        Self::resolve(stored, |n| std::env::var(n).ok())
    }

    /// Env first, then the stored value, then the default. `Ok(None)` when
    /// neither a URL nor a key is set anywhere (Prowlarr is not configured).
    pub fn resolve(
        stored: &[(String, String)],
        env: impl Fn(&str) -> Option<String>,
    ) -> Result<Option<Self>, IndexerError> {
        let get = |env_name: &str, key: &str| -> Option<String> {
            env(env_name)
                .filter(|v| !v.trim().is_empty())
                .or_else(|| {
                    stored
                        .iter()
                        .rev()
                        .find(|(k, _)| k == key)
                        .map(|(_, v)| v.clone())
                })
                .map(|v| v.trim().to_string())
                .filter(|v| !v.is_empty())
        };
        let url = get(ENV_URL, KEY_URL);
        let key = get(ENV_API_KEY, KEY_API_KEY);
        let (url, key) = match (url, key) {
            (None, None) => return Ok(None),
            (Some(u), Some(k)) => (u, k),
            (None, Some(_)) => return Err(IndexerError::Config(format!("{KEY_URL} is not set"))),
            (Some(_), None) => {
                return Err(IndexerError::Config(format!("{KEY_API_KEY} is not set")));
            }
        };
        if !(url.starts_with("http://") || url.starts_with("https://")) {
            return Err(IndexerError::Config(format!(
                "{KEY_URL} must start with http:// or https://"
            )));
        }
        let num = |env_name: &str, key: &str, default: u64| -> Result<u64, IndexerError> {
            match get(env_name, key) {
                None => Ok(default),
                Some(v) => v
                    .parse::<u64>()
                    .map_err(|_| IndexerError::Config(format!("{key} is not a number"))),
            }
        };
        let mut budget = BudgetLimits {
            hits_per_day: num(ENV_HITS, KEY_HITS, DEFAULT_HITS_PER_DAY.into())?.min(u32::MAX.into())
                as u32,
            grabs_per_day: num(ENV_GRABS, KEY_GRABS, DEFAULT_GRABS_PER_DAY.into())?
                .min(u32::MAX.into()) as u32,
            backoff_secs: num(ENV_BACKOFF, KEY_BACKOFF, DEFAULT_BACKOFF_SECS)?
                .min(MAX_BACKOFF_SECS),
            per_indexer: HashMap::new(),
        };
        for (k, v) in stored {
            let Some(rest) = k.strip_prefix(KEY_PREFIX_BUDGET) else {
                continue;
            };
            let Some((id, what)) = rest.split_once('.') else {
                continue;
            };
            let Ok(id) = id.parse::<i64>() else { continue };
            let Ok(n) = v.trim().parse::<u32>() else {
                return Err(IndexerError::Config(format!("{k} is not a number")));
            };
            let e = budget.per_indexer.entry(id).or_default();
            match what {
                "hits_per_day" => e.0 = Some(n),
                "grabs_per_day" => e.1 = Some(n),
                _ => {}
            }
        }
        Ok(Some(Self {
            url: url.trim_end_matches('/').to_string(),
            api_key: Secret::new(key),
            budget,
        }))
    }
}
