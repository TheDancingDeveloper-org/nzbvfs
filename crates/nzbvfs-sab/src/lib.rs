//! SABnzbd-compatible HTTP API for Sonarr and Radarr.
//!
//! The API is a thin view over the catalogue and the engine: `addfile` stores
//! the NZB in a `pending` row and returns an `nzo_id`; a background
//! [`Engine::open`](nzbvfs_engine::Engine::open) publishes the members, and
//! the queue and history are derived from those rows. Nothing about a job is
//! kept only in memory, so a restart does not lose it.
//!
//! Wire shapes follow SAB 5.0.4 and the Sonarr/Radarr client contract: every
//! response is HTTP 200, API-key failures are `{"status": false, "error": ...}`
//! rather than a 4xx, and the fields the clients actually read are always
//! present. `output=json` selects JSON; `output=xml` selects XML, and a caller
//! with neither and no JSON `Accept` gets the legacy XML default.
//!
//! `/health` reports the provider pool, the mount and the cache fill;
//! `/metrics` exposes Prometheus counters.

mod api;
mod http;
mod multipart;
pub mod settings;
mod xml;

pub use api::{
    BlockedTitle, CacheHealth, Category, EpisodeOwner, ImportView, PoolHealth, SabConfig,
    SabService, SyncImport, SyncSnapshot, SyncViewFn, VERSION, set_recheck_panic_for,
    set_repair_budget_window_ms, web::esc,
};
pub use http::{Handler, Request, Response};
pub use settings::SettingsResolver;
