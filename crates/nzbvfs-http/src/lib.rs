//! Read-only HTTP/WebDAV view of the catalogue, for an rclone mount.
//!
//! This is the POC for WI-4500 (design: `docs/design/http-serving.md`): the
//! same tree the FUSE mount shows (`/complete/...`, `/library/...`) served as
//! `PROPFIND` listings and `GET` with `Range`, so a host mounts it with
//! `rclone mount :webdav:` and nzbvfs needs no `/dev/fuse` or privileges.
//!
//! It is off unless `NZBVFS_HTTP_LISTEN` is set (see [`start_from_env`]); the
//! FUSE mount stays the default.
//!
//! - [`Library`] / [`FileReader`] are the seam; [`CatalogLibrary`] is the real
//!   implementation over [`Catalog`](nzbvfs_catalog::Catalog) and
//!   [`Engine`](nzbvfs_engine::Engine), using the calls `nzbvfs-fuse` does
//!   (`Catalog::stat`/`list_dir`/`member`, `Engine::reopen_named`,
//!   `Member::read_at`).
//! - [`serve`] is the server.

mod library;
mod server;
mod util;

use std::env;
use std::io;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

pub use library::{BoxFuture, CatalogLibrary, Entry, FileReader, Kind, Library, LibraryError};
pub use server::{HttpConfig, serve};

use nzbvfs_catalog::Catalog;
use nzbvfs_engine::{ByteSource, Engine};
use tokio::net::TcpListener;

/// Read the server settings from the environment:
///
/// - `NZBVFS_HTTP_TOKEN` — shared secret (bearer, or Basic password). Unset
///   means LAN-only.
/// - `NZBVFS_HTTP_CHUNK_KIB` — read/write step, default 1024.
/// - `NZBVFS_HTTP_MAX_CONNECTIONS` — default 256.
pub fn config_from_env() -> io::Result<HttpConfig> {
    let mut config = HttpConfig {
        token: env::var("NZBVFS_HTTP_TOKEN").ok().filter(|t| !t.is_empty()),
        ..HttpConfig::default()
    };
    if let Some(kib) = env_number("NZBVFS_HTTP_CHUNK_KIB")? {
        config.chunk_bytes = (kib.max(4) as usize) * 1024;
    }
    if let Some(max) = env_number("NZBVFS_HTTP_MAX_CONNECTIONS")? {
        config.max_connections = max.max(1) as usize;
    }
    config.idle_timeout = Duration::from_secs(60);
    Ok(config)
}

fn env_number(name: &str) -> io::Result<Option<u64>> {
    match env::var(name) {
        Ok(value) => value.trim().parse().map(Some).map_err(|error| {
            io::Error::new(io::ErrorKind::InvalidInput, format!("{name}: {error}"))
        }),
        Err(_) => Ok(None),
    }
}

/// Bind `listen` and serve the catalogue in a background task, configured from
/// the environment. Returns the bound address. The server lives as long as the
/// runtime; a bind failure is returned, a later accept failure is logged.
pub async fn start_from_env<S: ByteSource>(
    catalog: Catalog,
    engine: Arc<Engine<S>>,
    listen: &str,
) -> io::Result<SocketAddr> {
    let config = config_from_env()?;
    let listener = TcpListener::bind(listen).await.map_err(|error| {
        io::Error::other(format!(
            "cannot bind the HTTP/WebDAV server to {listen}: {error}"
        ))
    })?;
    let addr = listener.local_addr()?;
    if config.token.is_none() {
        log::warn!(
            "nzbvfs-http: no NZBVFS_HTTP_TOKEN: serving LAN clients only (loopback, private, tailnet)"
        );
    }
    let library = Arc::new(CatalogLibrary::new(
        catalog,
        engine,
        tokio::runtime::Handle::current(),
    ));
    tokio::spawn(async move {
        if let Err(error) = serve(listener, library, config).await {
            log::error!("nzbvfs-http: server stopped: {error}");
        }
    });
    Ok(addr)
}
