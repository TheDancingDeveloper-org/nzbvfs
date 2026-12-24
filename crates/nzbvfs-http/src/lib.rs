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
//! - The ready tree (WI-5512) is served under [`READY_ROOT`] (`/ready`):
//!   nzbvault's bound slots at Ether's paths. A rebind keeps an open reader,
//!   and the requests that follow it within [`READY_REBIND_GRACE`], on the
//!   old member.

mod library;
mod server;
mod util;

use std::env;
use std::io;
use std::net::{IpAddr, SocketAddr};
use std::sync::Arc;
use std::time::Duration;

pub use library::{
    BoxFuture, CatalogLibrary, Entry, FileReader, Kind, Library, LibraryError, READY_REBIND_GRACE,
    READY_ROOT, ReadyFailureReason, ReadyFailureSink, ReadyReadFailure,
};
pub use server::{HttpConfig, serve};

use nzbvfs_catalog::Catalog;
use nzbvfs_engine::{ByteSource, Engine};
use tokio::net::TcpListener;

/// Read the server settings from the environment:
///
/// - `NZBVFS_HTTP_TOKEN` — shared secret (bearer, or Basic password). When set,
///   every request needs it. Unset or empty is allowed only on a loopback
///   `NZBVFS_HTTP_LISTEN` (see [`start_from_env`]).
/// - `NZBVFS_HTTP_CHUNK_KIB` — read/write step, default 1024.
/// - `NZBVFS_HTTP_MAX_CONNECTIONS` — default 256.
/// - `NZBVFS_HTTP_READ_TIMEOUT_SECS` — most one body read, repair wait
///   included, may take before the response is aborted; default 30.
/// - `NZBVFS_HTTP_WRITE_TIMEOUT_SECS` — most one socket write may take;
///   default 60.
/// - `NZBVFS_HTTP_HEAD_GRACE_MS` — how long the first body read may take
///   before the status line and headers go out without it (a slow cold
///   segment then no longer delays the headers); default 1000, 0 sends the
///   head at once.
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
    if let Some(secs) = env_number("NZBVFS_HTTP_READ_TIMEOUT_SECS")? {
        config.read_timeout = Duration::from_secs(secs.max(1));
    }
    if let Some(secs) = env_number("NZBVFS_HTTP_WRITE_TIMEOUT_SECS")? {
        config.write_timeout = Duration::from_secs(secs.max(1));
    }
    if let Some(ms) = env_number("NZBVFS_HTTP_HEAD_GRACE_MS")? {
        config.head_grace = Duration::from_millis(ms);
    }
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

/// Whether `ip` is a loopback address (IPv4-mapped IPv6 included).
fn is_loopback(ip: IpAddr) -> bool {
    match ip {
        IpAddr::V4(v4) => v4.is_loopback(),
        IpAddr::V6(v6) => {
            v6.is_loopback() || v6.to_ipv4_mapped().is_some_and(|v4| v4.is_loopback())
        }
    }
}

/// Bind `listen`, refusing a non-loopback address when no token is set: an
/// address is not authentication, so an exposed listener must have one.
async fn bind_checked(listen: &str, config: &HttpConfig) -> io::Result<TcpListener> {
    let listener = TcpListener::bind(listen).await.map_err(|error| {
        io::Error::other(format!(
            "cannot bind the HTTP/WebDAV server to {listen}: {error}"
        ))
    })?;
    let addr = listener.local_addr()?;
    if config.token.is_none() && !is_loopback(addr.ip()) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!(
                "NZBVFS_HTTP_LISTEN={listen} is not a loopback address and NZBVFS_HTTP_TOKEN is unset or empty: \
                 refusing to serve the catalogue unauthenticated; set NZBVFS_HTTP_TOKEN, \
                 or listen on 127.0.0.1"
            ),
        ));
    }
    Ok(listener)
}

/// Bind `listen` and serve the catalogue in a background task, configured from
/// the environment. Returns the bound address. The server lives as long as the
/// runtime; a bind failure is returned, a later accept failure is logged.
///
/// A listener on a non-loopback address needs `NZBVFS_HTTP_TOKEN`; without it
/// this returns an error. On loopback without a token the server runs
/// unauthenticated (logged once). With a token every request must present it.
pub async fn start_from_env<S: ByteSource>(
    catalog: Catalog,
    engine: Arc<Engine<S>>,
    listen: &str,
) -> io::Result<SocketAddr> {
    start_from_env_with(catalog, engine, listen, None, None).await
}

/// [`start_from_env`], reporting ready-path reads that fail for good to
/// `ready_failures` (WI-5513).
pub async fn start_from_env_with<S: ByteSource>(
    catalog: Catalog,
    engine: Arc<Engine<S>>,
    listen: &str,
    ready_failures: Option<Arc<dyn ReadyFailureSink>>,
    streams: Option<Arc<nzbvfs_article::StreamBoard>>,
) -> io::Result<SocketAddr> {
    let config = config_from_env()?;
    let listener = bind_checked(listen, &config).await?;
    let addr = listener.local_addr()?;
    if config.token.is_none() {
        log::warn!(
            "nzbvfs-http: no NZBVFS_HTTP_TOKEN: serving unauthenticated, loopback only ({addr})"
        );
    }
    let mut library = CatalogLibrary::new(catalog, engine, tokio::runtime::Handle::current());
    if let Some(sink) = ready_failures {
        library = library.with_ready_failures(sink);
    }
    if let Some(board) = streams {
        library = library.with_stream_board(board);
    }
    let library = Arc::new(library);
    tokio::spawn(async move {
        if let Err(error) = serve(listener, library, config).await {
            log::error!("nzbvfs-http: server stopped: {error}");
        }
    });
    Ok(addr)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn config(token: Option<&str>) -> HttpConfig {
        HttpConfig {
            token: token.map(String::from),
            ..HttpConfig::default()
        }
    }

    #[tokio::test]
    async fn refuses_non_loopback_without_a_token() {
        for token in [None, Some("")] {
            let config = config(token.filter(|t| !t.is_empty()));
            let error = bind_checked("0.0.0.0:0", &config).await.unwrap_err();
            let text = error.to_string();
            assert!(text.contains("NZBVFS_HTTP_LISTEN"), "{text}");
            assert!(text.contains("NZBVFS_HTTP_TOKEN"), "{text}");
        }
    }

    #[tokio::test]
    async fn loopback_without_a_token_binds() {
        let listener = bind_checked("127.0.0.1:0", &config(None)).await.unwrap();
        assert!(listener.local_addr().unwrap().ip().is_loopback());
    }

    #[tokio::test]
    async fn non_loopback_with_a_token_binds() {
        bind_checked("0.0.0.0:0", &config(Some("s3cret")))
            .await
            .unwrap();
    }
}
