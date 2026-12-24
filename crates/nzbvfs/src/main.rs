//! nzbvfs entry point: mount the catalogue over FUSE and serve the SAB API.
//!
//! The process is configured by one JSON file named by `NZBVFS_CONFIG`:
//!
//! ```json
//! {
//!   "usenet": { "servers": [ { "host": "news.example", "port": 563,
//!                              "username": "u", "password": "p" } ] },
//!   "cache": { "dir": "/var/cache/nzbvfs", "budget_bytes": 268435456 },
//!   "fuse": { "mountpoint": "/mnt/nzbvfs", "complete_dir": "/mnt/nzbvfs/complete" }
//! }
//! ```
//!
//! `cache` is optional. `NZBVFS_MOUNT`, `NZBVFS_CACHE` and `NZBVFS_CATALOGUE`
//! override the mount point, the cache directory and the catalogue path. The
//! catalogue defaults to `catalogue.sqlite` beside the config file.
//!
//! The SABnzbd-compatible API starts only when `NZBVFS_API_KEY` is set: it
//! listens on `NZBVFS_LISTEN` (default `0.0.0.0:8080`) and reports
//! `misc.complete_dir` as `complete_dir` from the `fuse` section, absolutised
//! on the mount. `NZBVFS_CATEGORIES` is `tv,movies` or `tv:tv,movies:films`.
//! Without an API key the process mounts FUSE only.
//!
//! `NZBVFS_HTTP_LISTEN` (e.g. `0.0.0.0:8081`) also serves the catalogue as
//! read-only HTTP/WebDAV for an rclone mount (WI-4500 POC, see
//! `docs/design/http-serving.md`); `NZBVFS_HTTP_TOKEN` is its shared secret,
//! required on every request when set. A non-loopback listen address without
//! a token is refused at start; loopback without one serves unauthenticated.
//!
//! `NZBVFS_READY_URL` (nzbvault's base URL) turns on the ready intake
//! (WI-5512): nzbvault's bound slots are opened and published in the ready
//! tree, which the HTTP server serves under `/ready` at Ether's paths.
//! `NZBVFS_READY_TOKEN_FILE` names the read token's file (required with the
//! URL); `NZBVFS_READY_FEEDBACK_TOKEN_FILE` the verifier token for
//! `/ready/feedback` (default: the read token). Tuning: see
//! `nzbvfs_ready::config_from_env`.
//!
//! `NZBVFS_BUDGET_URL` (nzbvault's base URL) turns on the connection budget
//! (WI-5520, ED-11, atlas client only): nzbvfs reports its socket demand per
//! server to nzbvault's arbiter and opens only as many sockets as it is
//! granted, urgent reads first. `NZBVFS_BUDGET_FLOOR` (default 8) is the
//! grant per server while nzbvault cannot be reached.
//! `NZBVFS_BUDGET_INTAKE_MAX` (default 16, 0 = a trickle of one) is the most
//! sockets intake work adds to a server's demand. The token is
//! `NZBVFS_BUDGET_TOKEN_FILE`, else the ready feedback token, else the ready
//! read token. Unset, the pool behaves as before.
//!
//! `NZBVFS_NO_FUSE` (`1`/`true`/`yes`) runs headless (WI-5530, ED-3): no FUSE
//! mount, so no `/dev/fuse` or privileges, and the `fuse` section may be
//! absent. The SAB API, HTTP/WebDAV, ready intake and budget client run as
//! usual until SIGTERM/SIGINT. Startup is refused unless `NZBVFS_HTTP_LISTEN`
//! or `NZBVFS_API_KEY` is set, so headless mode never idles serving nothing.

use std::env;
use std::fs;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use atlas::config::UsenetServer;
use nzbvfs_article::{
    A4fArticleSource, ArticleSource, AtlasArticleSource, DEFAULT_PIPELINE_DEPTH,
    DEFAULT_STAT_DEPTH, NzbNntpArticleSource, Presence, PriorityArticleSource, RepairSink,
    RetryArticleSource, SourceConfig, StreamBoard, StreamFirstConfig, apply_direct_caps,
};
use nzbvfs_cache::{CacheConfig, Fetcher, SegmentCache};
use nzbvfs_catalog::Catalog;
use nzbvfs_engine::audit::{AuditConfig, BACKFILL_STRIDE, Gate, backfill_pass, now_secs, run_once};
use nzbvfs_engine::completeness::Mode;
use nzbvfs_engine::{
    ArticleError, Decoded, Engine, MessageId, NullRepairSink, RepairPolicy, SizeHint,
};
use nzbvfs_fuse::{MountConfig, mount};
use nzbvfs_sab::{CacheHealth, Category, PoolHealth, SabConfig, SabService};
use serde::Deserialize;
use tokio::net::TcpListener;

mod sync_import;

/// Default cap on one stream's readahead window, in MiB (`NZBVFS_PREFETCH_MAX_WINDOW_MIB`).
/// 64 MiB held too many articles per stream for the provider pool to feed
/// several streams at once; 16 MiB keeps each stream ahead without starving the rest.
const DEFAULT_PREFETCH_MAX_WINDOW_MIB: u32 = 256;

/// Default decoded-segment cache budget, matching the fixture's config.
const DEFAULT_CACHE_BYTES: u64 = 256 * 1024 * 1024;

#[derive(Deserialize)]
struct Config {
    #[serde(default)]
    usenet: Usenet,
    #[serde(default)]
    cache: Option<Cache>,
    #[serde(default)]
    fuse: Option<Fuse>,
}

#[derive(Deserialize, Default)]
struct Usenet {
    servers: Vec<ServerEndpoint>,
}

/// One provider entry, field-for-field what `atlas::config::UsenetServer` reads.
#[derive(Deserialize)]
struct ServerEndpoint {
    host: String,
    port: u16,
    username: String,
    password: String,
    #[serde(default)]
    ssl: Option<bool>,
    #[serde(default)]
    connections: Option<u32>,
    #[serde(default = "default_priority")]
    priority: i64,
    #[serde(default)]
    compress: Option<bool>,
    #[serde(default)]
    index: Option<bool>,
    #[serde(default)]
    key: Option<String>,
    #[serde(default)]
    fallback: Option<bool>,
}

#[derive(Deserialize)]
struct Cache {
    #[serde(default)]
    dir: Option<PathBuf>,
    #[serde(default = "default_cache_bytes")]
    budget_bytes: u64,
}

#[derive(Deserialize)]
struct Fuse {
    #[serde(default)]
    mountpoint: Option<PathBuf>,
    #[serde(default)]
    complete_dir: PathBuf,
    #[serde(default = "default_uid")]
    uid: u32,
    #[serde(default = "default_gid")]
    gid: u32,
}

fn default_priority() -> i64 {
    1
}

fn default_cache_bytes() -> u64 {
    DEFAULT_CACHE_BYTES
}

fn default_uid() -> u32 {
    1000
}

fn default_gid() -> u32 {
    1000
}

/// Which NNTP client fetches articles (`NZBVFS_NNTP_CLIENT`: `atlas`, `a4f` or
/// `nzb-nntp`; the last pipelines `NZBVFS_NNTP_PIPELINE` requests per
/// connection, default 4). Atlas stays
/// the default and keeps repair, RAR and zip; only article fetch is swappable.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum NntpClient {
    Atlas,
    A4f,
    NzbNntp,
}

impl NntpClient {
    fn from_env() -> io::Result<Self> {
        match env::var("NZBVFS_NNTP_CLIENT") {
            Ok(value) => Self::parse(&value),
            Err(_) => Ok(NntpClient::Atlas),
        }
    }

    fn parse(value: &str) -> io::Result<Self> {
        match value.trim().to_ascii_lowercase().as_str() {
            "" | "atlas" => Ok(NntpClient::Atlas),
            "a4f" => Ok(NntpClient::A4f),
            "nzb-nntp" => Ok(NntpClient::NzbNntp),
            other => Err(invalid(format!(
                "NZBVFS_NNTP_CLIENT: `{other}` is not `atlas`, `a4f` or `nzb-nntp`"
            ))),
        }
    }
}

/// The selected client's source, with or without the durable segment cache in
/// front of it.
enum Backend {
    Direct(AtlasArticleSource),
    Cached(Fetcher<AtlasArticleSource>),
    A4fDirect(A4fArticleSource),
    A4fCached(Fetcher<A4fArticleSource>),
    NzbNntpDirect(NzbNntpArticleSource),
    NzbNntpCached(Fetcher<NzbNntpArticleSource>),
}

impl ArticleSource for Backend {
    async fn fetch(&self, id: &MessageId, hint: SizeHint) -> Result<Decoded, ArticleError> {
        match self {
            Backend::Direct(source) => ArticleSource::fetch(source, id, hint).await,
            Backend::Cached(fetcher) => fetcher.get(id, hint).await,
            Backend::A4fDirect(source) => ArticleSource::fetch(source, id, hint).await,
            Backend::A4fCached(fetcher) => fetcher.get(id, hint).await,
            Backend::NzbNntpDirect(source) => ArticleSource::fetch(source, id, hint).await,
            Backend::NzbNntpCached(fetcher) => fetcher.get(id, hint).await,
        }
    }

    /// STAT only: the cache and its counters are not touched.
    async fn exists(&self, id: &MessageId) -> Presence {
        match self {
            Backend::Direct(source) => ArticleSource::exists(source, id).await,
            Backend::Cached(fetcher) => ArticleSource::exists(fetcher.source(), id).await,
            Backend::A4fDirect(source) => ArticleSource::exists(source, id).await,
            Backend::A4fCached(fetcher) => ArticleSource::exists(fetcher.source(), id).await,
            Backend::NzbNntpDirect(source) => ArticleSource::exists(source, id).await,
            Backend::NzbNntpCached(fetcher) => ArticleSource::exists(fetcher.source(), id).await,
        }
    }
}

/// The backend, behind the fetch-priority wrapper when `NZBVFS_FETCH_PRIORITY`
/// is on (WI-4501). Off, every call goes straight to the backend.
enum Source {
    Plain(Backend),
    Priority(PriorityArticleSource<Backend>),
}

impl ArticleSource for Source {
    async fn fetch(&self, id: &MessageId, hint: SizeHint) -> Result<Decoded, ArticleError> {
        match self {
            Source::Plain(source) => ArticleSource::fetch(source, id, hint).await,
            Source::Priority(source) => ArticleSource::fetch(source, id, hint).await,
        }
    }

    async fn exists(&self, id: &MessageId) -> Presence {
        match self {
            Source::Plain(source) => ArticleSource::exists(source, id).await,
            Source::Priority(source) => ArticleSource::exists(source, id).await,
        }
    }
}

/// How long the auditor waits when nothing is due.
const AUDIT_IDLE: Duration = Duration::from_secs(60);

/// The one-off backfill (WI-4507): a sampled completeness check over every
/// library member not yet visited. Resumes after a restart; finished when
/// none remain.
async fn backfill_loop(
    store: Catalog,
    source: Arc<RetryArticleSource<Source>>,
    batch: usize,
    concurrency: usize,
) {
    let mut seen = std::collections::HashMap::new();
    let mut visited = 0usize;
    loop {
        match backfill_pass(
            &store,
            source.as_ref(),
            concurrency,
            batch,
            now_secs(),
            &mut seen,
            Mode::Sampled {
                stride: BACKFILL_STRIDE,
            },
        )
        .await
        {
            Ok(0) => break,
            Ok(n) => visited += n,
            Err(error) => {
                log::warn!(
                    "audit backfill: {error}; retrying in {}s",
                    AUDIT_IDLE.as_secs()
                );
                tokio::time::sleep(AUDIT_IDLE).await;
            }
        }
    }
    log::info!("nzbvfs: audit backfill finished, {visited} member(s) checked");
}

/// The playability auditor (WI-4449). Runs until the process exits.
async fn audit_loop(
    store: Catalog,
    source: Arc<RetryArticleSource<Source>>,
    cfg: AuditConfig,
    backfill: bool,
    backfill_concurrency: usize,
) {
    let gate = Gate::new(cfg.rate_per_sec);
    if backfill {
        // Beside the regular audit, not before it.
        let (store, source, batch) = (store.clone(), source.clone(), cfg.batch * 4);
        tokio::spawn(async move {
            backfill_loop(store, source, batch, backfill_concurrency).await;
        });
    }
    loop {
        match run_once(&store, source.as_ref(), &gate, &cfg, now_secs()).await {
            Ok(0) => tokio::time::sleep(AUDIT_IDLE).await,
            Ok(checked) => log::debug!("audit: {checked} member(s) audited"),
            Err(error) => {
                log::warn!("audit: {error}; retrying in {}s", AUDIT_IDLE.as_secs());
                tokio::time::sleep(AUDIT_IDLE).await;
            }
        }
    }
}

/// `nzbvfs probe ...` (WI-5513) runs the probe and exits before the server's
/// logger and runtime start; anything else is the server.
fn main() {
    let args: Vec<String> = env::args().skip(1).collect();
    if args.first().map(String::as_str) == Some("probe") {
        std::process::exit(nzbvfs::probe::run_cli(&args[1..]));
    }
    serve();
}

#[tokio::main]
async fn serve() {
    init_logging();
    if let Err(error) = run().await {
        eprintln!("nzbvfs: {error}");
        std::process::exit(1);
    }
}

/// Install the process logger. Without one every `log::` call in the library
/// crates is silently dropped. The filter is `NZBVFS_LOG`, else `RUST_LOG`,
/// else `info` (env_logger syntax, e.g. `nzbvfs_fuse=debug,info`).
fn init_logging() {
    let filter = env::var("NZBVFS_LOG")
        .or_else(|_| env::var("RUST_LOG"))
        .unwrap_or_else(|_| "info".to_string());
    env_logger::Builder::new()
        .parse_filters(&filter)
        .format_timestamp_millis()
        .init();
    log::info!("nzbvfs: logging at {filter}");
}

/// `nzbvfs --reset-audit-breaker`: clear the auditor's circuit-breaker latch
/// and exit (WI-4450). Run it after a person has looked at why the breaker
/// tripped. The running auditor reads the latch on every pass, so no restart
/// is needed.
fn reset_audit_breaker() -> io::Result<()> {
    let catalogue_path = match env::var_os("NZBVFS_CATALOGUE") {
        Some(path) => PathBuf::from(path),
        None => env::var_os("NZBVFS_CONFIG")
            .map(PathBuf::from)
            .ok_or_else(|| invalid("set NZBVFS_CATALOGUE or NZBVFS_CONFIG"))?
            .with_file_name("catalogue.sqlite"),
    };
    let catalogue = Catalog::open(&catalogue_path).map_err(|error| {
        io::Error::other(format!(
            "cannot open catalogue {}: {error}",
            catalogue_path.display()
        ))
    })?;
    catalogue
        .reset_audit_breaker()
        .map_err(|error| io::Error::other(error.to_string()))?;
    println!(
        "nzbvfs: audit breaker cleared in {}",
        catalogue_path.display()
    );
    Ok(())
}

async fn run() -> io::Result<()> {
    if env::args().any(|arg| arg == "--reset-audit-breaker") {
        return reset_audit_breaker();
    }
    let config_path = env::var_os("NZBVFS_CONFIG")
        .map(PathBuf::from)
        .ok_or_else(|| invalid("NZBVFS_CONFIG is not set: point it at the nzbvfs JSON config"))?;
    let raw: serde_json::Value =
        serde_json::from_slice(&fs::read(&config_path).map_err(|error| {
            io::Error::new(
                error.kind(),
                format!("cannot read {}: {error}", config_path.display()),
            )
        })?)
        .map_err(|error| {
            invalid(format!(
                "cannot parse {} as JSON: {error}",
                config_path.display()
            ))
        })?;
    let mut config: Config = serde_json::from_value(raw.clone()).map_err(|error| {
        invalid(format!(
            "cannot parse {} as JSON: {error}",
            config_path.display()
        ))
    })?;

    let catalogue_path = env::var_os("NZBVFS_CATALOGUE")
        .map(PathBuf::from)
        .unwrap_or_else(|| config_path.with_file_name("catalogue.sqlite"));
    let catalogue = Catalog::open(&catalogue_path).map_err(|error| {
        io::Error::other(format!(
            "cannot open catalogue {}: {error}",
            catalogue_path.display()
        ))
    })?;

    // WI-4552: environment and config file win; the database fills the rest.
    let resolver = nzbvfs_sab::SettingsResolver::new(raw);
    let setting = |key: &str| resolver.value(&catalogue, key);
    apply_provider_settings(&mut config.usenet.servers, &setting)?;
    let no_fuse = env_flag("NZBVFS_NO_FUSE", false)?;
    check_headless_outputs(
        no_fuse,
        env::var("NZBVFS_HTTP_LISTEN").is_ok_and(|listen| !listen.trim().is_empty()),
        setting("sab.api_key").is_some_and(|key| !key.is_empty()),
    )?;
    let fuse_mountpoint = setting("mount.path")
        .map(PathBuf::from)
        .or_else(|| config.fuse.as_ref().and_then(|f| f.mountpoint.clone()));
    let fuse_complete_dir = setting("mount.complete_dir")
        .map(PathBuf::from)
        .or_else(|| config.fuse.as_ref().map(|f| f.complete_dir.clone()))
        .filter(|dir| !dir.as_os_str().is_empty());
    validate_startup_paths(
        fuse_mountpoint.as_deref(),
        fuse_complete_dir.as_deref(),
        setting("sab.listen").as_deref(),
    )?;
    let (uid, gid) = config
        .fuse
        .as_ref()
        .map_or((default_uid(), default_gid()), |f| (f.uid, f.gid));
    let fuse = Fuse {
        mountpoint: fuse_mountpoint,
        complete_dir: fuse_complete_dir
            .or_else(|| no_fuse.then(|| PathBuf::from(HEADLESS_COMPLETE_DIR)))
            .ok_or_else(|| {
            invalid(format!(
                "{} has no `fuse.complete_dir` and NZBVFS_COMPLETE_DIR is not set: nothing to mount",
                config_path.display()
            ))
        })?,
        uid,
        gid,
    };
    let fuse = &fuse;
    if config.usenet.servers.is_empty() {
        return Err(invalid(
            "no usenet provider: set `usenet.servers` or NZBVFS_PROVIDER_HOST",
        ));
    }

    // Sync is off unless NZBVFS_SYNC is on, and off means absent: no task, no
    // arr connection, no sync table. A bad sync setting is a start-up error.
    let sync_config = nzbvfs_sync::SyncConfig::from_lookup(|name| {
        nzbvfs_sab::settings::SETTINGS
            .iter()
            .find(|def| def.env == name)
            .map_or_else(|| env::var(name).ok(), |def| setting(def.key))
    })
    .map_err(|error| invalid(error.to_string()))?;
    let _sync = nzbvfs_sync::start(
        &sync_config,
        &catalogue,
        Arc::new(nzbvfs_sync::Metrics::new()),
    )
    .map_err(|error| io::Error::other(error.to_string()))?;
    let sync_snapshot = _sync.as_ref().map(|h| h.snapshot.clone());

    // The filesystem serves the mount root as `/`, so a stored path must not
    // carry the host prefix. Repair a catalogue written before rows became
    // relative; this is a no-op on one that is already relative.
    if let Some(prefix) = env::var("NZBVFS_MOUNT").ok().or_else(|| {
        fuse.mountpoint
            .as_ref()
            .map(|path| path.display().to_string())
    }) && let Err(error) = catalogue.rebind_mount_prefix(&prefix)
    {
        return Err(io::Error::other(format!(
            "cannot rebind catalogue paths below {prefix}: {error}"
        )));
    }

    let servers = atlas_servers(&config.usenet.servers);
    let cache_root = env::var_os("NZBVFS_CACHE")
        .map(PathBuf::from)
        .or_else(|| config.cache.as_ref().and_then(|cache| cache.dir.clone()));
    if config.cache.is_some() && cache_root.is_none() {
        return Err(invalid(
            "the `cache` section has no `dir` and NZBVFS_CACHE is not set",
        ));
    }
    // Keep the configured cache directory for `statfs`; the match below moves
    // `cache_root` into the cache itself.
    let cache_dir_for_statfs = cache_root.clone();
    let cache: Option<Arc<SegmentCache>> = match cache_root {
        Some(root) => {
            let budget = config
                .cache
                .as_ref()
                .map_or(DEFAULT_CACHE_BYTES, |cache| cache.budget_bytes);
            let cache =
                SegmentCache::open(CacheConfig::new(root.clone(), budget)).map_err(|error| {
                    io::Error::other(format!(
                        "cannot open segment cache at {}: {error}",
                        root.display()
                    ))
                })?;
            Some(Arc::new(cache))
        }
        None => None,
    };
    let client = NntpClient::from_env()?;
    log::info!("article fetch client: {client:?}");
    // Requests in flight per connection for the nzb-nntp client; ignored by
    // the others, which send one request per round trip.
    let pipeline = env_u32("NZBVFS_NNTP_PIPELINE", DEFAULT_PIPELINE_DEPTH as u32)? as usize;
    if pipeline == 0 {
        return Err(invalid(
            "NZBVFS_NNTP_PIPELINE: must be at least 1 (1 is no pipelining)",
        ));
    }
    // WI-4525: STATs in flight per lane, independent of the BODY pipeline.
    let stat_depth = env_u32("NZBVFS_NNTP_STAT_DEPTH", DEFAULT_STAT_DEPTH as u32)? as usize;
    if stat_depth == 0 {
        return Err(invalid("NZBVFS_NNTP_STAT_DEPTH: must be at least 1"));
    }
    // WI-4522: direct provider mode. With the nzb-nntp client, providers in
    // NZBVFS_USENET_SERVERS and no NZBVFS_USENET_SERVERS_VIA_PROXY, nzbvfs
    // talks to each provider itself, held to 80% of its allowance. Otherwise
    // the servers are used as given (a proxy is one server).
    let direct = client == NntpClient::NzbNntp && direct_mode_from_env();
    let servers = if direct {
        let capped = apply_direct_caps(&servers);
        for (server, cap) in servers.iter().zip(&capped) {
            log::info!(
                "nzbvfs: direct provider {}:{} priority {} connections {} cap {}",
                server.host,
                server.port,
                server.priority,
                server.connections(),
                cap.connections()
            );
        }
        capped
    } else {
        servers
    };
    log::info!(
        "nzbvfs: nzb-nntp provider mode: {}",
        if direct {
            "direct (NZBVFS_USENET_SERVERS, no proxy)"
        } else {
            "as configured"
        }
    );
    let nzb_nntp = || {
        NzbNntpArticleSource::with_depths(&servers, SourceConfig::default(), pipeline, stat_depth)
    };
    // WI-5520 (ED-11), off unless NZBVFS_BUDGET_URL is set: ask nzbvault's
    // arbiter for NNTP sockets per server and open only as many as it grants
    // (NZBVFS_BUDGET_FLOOR per server while it cannot be reached). Unset, the
    // pool behaves exactly as before.
    let budget = match nzbvfs_ready::budget_from_env()? {
        Some(settings) if client == NntpClient::Atlas => {
            let budget = Arc::new(nzbvfs_article::SocketBudget::new(settings.floor));
            budget.set_intake_cap(settings.intake_max);
            nzbvfs_article::telemetry::global().register_budget(budget.clone());
            log::info!(
                "nzbvfs: connection budget on (NZBVFS_BUDGET_URL={}): floor {} per server, \
                 intake up to {}",
                settings.url,
                settings.floor,
                settings.intake_max
            );
            Some((budget, settings))
        }
        Some(_) => {
            log::warn!(
                "nzbvfs: NZBVFS_BUDGET_URL is set but the {client:?} client has no budget \
                 gate; only the atlas client follows nzbvault's grants"
            );
            None
        }
        None => None,
    };
    let atlas = || {
        let source = AtlasArticleSource::new(&servers);
        match &budget {
            Some((budget, _)) => source.with_budget(budget.clone()),
            None => source,
        }
    };
    let backend = match (client, cache.clone()) {
        (NntpClient::Atlas, Some(cache)) => Backend::Cached(Fetcher::new(atlas(), cache)),
        (NntpClient::Atlas, None) => Backend::Direct(atlas()),
        (NntpClient::A4f, Some(cache)) => {
            Backend::A4fCached(Fetcher::new(A4fArticleSource::new(&servers), cache))
        }
        (NntpClient::A4f, None) => Backend::A4fDirect(A4fArticleSource::new(&servers)),
        (NntpClient::NzbNntp, Some(cache)) => {
            Backend::NzbNntpCached(Fetcher::new(nzb_nntp(), cache))
        }
        (NntpClient::NzbNntp, None) => Backend::NzbNntpDirect(nzb_nntp()),
    };
    if let Some((budget, settings)) = budget {
        let api = Arc::new(settings.client()) as Arc<dyn nzbvfs_ready::budget::BudgetApi>;
        nzbvfs_ready::BudgetClient::new(budget, api).spawn()?;
    }
    // WI-4501: urgent reads before read-ahead at the client's door. Off until
    // oversight's paced bench passes, and then the pre-WI-4501 path exactly.
    // Stream-first (WI-6419) ranks classes that only the wrapper honours.
    let fetch_priority =
        env_flag("NZBVFS_FETCH_PRIORITY", false)? || env_flag("NZBVFS_STREAM_FIRST", false)?;
    let source = if fetch_priority {
        let connections: usize = servers.iter().map(|s| s.connections() as usize).sum();
        let slots = match client {
            NntpClient::NzbNntp => connections * pipeline,
            _ => connections,
        };
        log::info!(
            "nzbvfs: fetch priority on (NZBVFS_FETCH_PRIORITY=1): urgent before read-ahead, \
             {slots} client slots"
        );
        // WI-4678: hedge an urgent fetch that outlasts MULTIPLIER x the median
        // article latency, at most CAP_PCT percent of fetches. MULTIPLIER=0 off.
        let hedge = nzbvfs_article::HedgeConfig {
            multiplier: env_f64("NZBVFS_HEDGE_MULTIPLIER", 2.0)?,
            cap: env_f64("NZBVFS_HEDGE_CAP_PCT", 5.0)? / 100.0,
        };
        log::info!(
            "nzbvfs: hedged fetch: multiplier={} cap={:.1}% (NZBVFS_HEDGE_MULTIPLIER, NZBVFS_HEDGE_CAP_PCT)",
            hedge.multiplier,
            hedge.cap * 100.0
        );
        let priority = PriorityArticleSource::new(backend, slots).with_hedge(hedge);
        let (slots, reserve, intake_min) = priority.limits();
        log::info!(
            "nzbvfs: fetch priority limits: slots={slots} reserve={reserve} intake_min={intake_min}"
        );
        Source::Priority(priority)
    } else {
        log::info!("nzbvfs: fetch priority off (NZBVFS_FETCH_PRIORITY=0): FIFO at the client");
        Source::Plain(backend)
    };
    let sink: Arc<dyn RepairSink> = match cache.clone() {
        Some(cache) => cache,
        None => Arc::new(NullRepairSink),
    };
    let repair = RepairPolicy::new(
        env_u32("NZBVFS_REPAIR_MAX_BLOCKS_PER_HOUR", 64)?,
        Duration::from_millis(env_u64("NZBVFS_REPAIR_DEADLINE_MS", 2_000)?),
        sink,
    )
    .with_stream_settings(nzbvfs_engine::StreamSettings {
        memory_bytes: env_u64("NZBVFS_REPAIR_MEMORY_MIB", 256)?.max(1) * 1024 * 1024,
        fetch_window: env_u32("NZBVFS_REPAIR_FETCH_WINDOW", 16)?.max(1) as usize,
        ..nzbvfs_engine::StreamSettings::default()
    });
    // Readahead only pays when fetched articles are kept (#32).
    let prefetch = if cache.is_some() {
        env_u32("NZBVFS_PREFETCH_CONCURRENCY", 192)? as usize
    } else {
        0
    };
    let prefetch_window_mib = u64::from(
        env_u32(
            "NZBVFS_PREFETCH_MAX_WINDOW_MIB",
            DEFAULT_PREFETCH_MAX_WINDOW_MIB,
        )?
        .max(1),
    );
    // The WI-4497 fair-share scheduler is off unless NZBVFS_FAIR_SHARE is on:
    // off is the pre-WI-4497 scheduling (per-stream cap only).
    let fair_share = env_flag("NZBVFS_FAIR_SHARE", false)?;
    // WI-4519: a busy provider or proxy is retried with backoff, never an EIO
    // or a failed job until the per-class deadline passes.
    let source = Arc::new(RetryArticleSource::new(source));
    // Probe cache (WI-4498): the few byte ranges a media probe reads, kept
    // apart from the segment cache so streaming never evicts them. Metadata-
    // sized: at most NZBVFS_PROBE_MEMBER_KIB per member (default 2 MiB) and
    // NZBVFS_PROBE_TOTAL_MIB overall. NZBVFS_PROBE_TOTAL_MIB=0 turns it off.
    let probe_total = env_u64("NZBVFS_PROBE_TOTAL_MIB", 4096)? * 1024 * 1024;
    let probe_member = env_u64("NZBVFS_PROBE_MEMBER_KIB", 2048)? * 1024;
    let probe_store = if probe_total == 0 || probe_member == 0 {
        None
    } else {
        let dir = env::var_os("NZBVFS_PROBE_DIR")
            .map(PathBuf::from)
            .or_else(|| {
                catalogue_path
                    .parent()
                    .map(|parent| parent.join("probe-cache"))
            })
            .ok_or_else(|| {
                invalid("NZBVFS_PROBE_DIR is not set and the catalogue has no parent")
            })?;
        let store = nzbvfs_engine::probe::ProbeStore::open(&dir, probe_member, probe_total)
            .map_err(|error| {
                io::Error::other(format!(
                    "cannot open probe cache at {}: {error}",
                    dir.display()
                ))
            })?;
        let ready = catalogue
            .members_with_nzo()
            .map_or(0, |members| members.len() as u64);
        log::info!(
            "nzbvfs: probe cache {} holds {} members ({} MiB); bound {} KiB/member, {} MiB total; \
             expected disk use for {ready} ready members is about {} MiB (about 1 MiB each)",
            dir.display(),
            store.members(),
            store.used_bytes() / (1024 * 1024),
            probe_member / 1024,
            probe_total / (1024 * 1024),
            (ready * 1024 * 1024).min(probe_total) / (1024 * 1024),
        );
        Some(Arc::new(store))
    };
    let mut engine = Engine::with_repair(source.clone(), nzbvfs_engine::DEFAULT_MAX_OPEN, repair);
    if let Some(store) = probe_store {
        engine = engine.with_probe_store(store);
    }
    let engine = Arc::new(
        engine
            .with_prefetch(prefetch)
            .with_prefetch_window(prefetch_window_mib * 1024 * 1024)
            .with_fair_share(fair_share)
            .with_burst_at_read(fetch_priority)
            .with_startup_articles(if fetch_priority {
                env_u64("NZBVFS_STARTUP_ARTICLES", 4)? as usize
            } else {
                0
            })
            .with_streaming(
                env_u32("NZBVFS_STREAM_INFLIGHT", 128)?.max(1) as usize,
                u64::from(env_u32("NZBVFS_STREAM_WINDOW_FLOOR_MIB", 64)?) * 1024 * 1024,
                u64::from(env_u32("NZBVFS_BURST_HEAD_MIB", 32)?) * 1024 * 1024,
                u64::from(env_u32(
                    "NZBVFS_BURST_TAIL_MIB",
                    if fair_share { 1 } else { 4 },
                )?) * 1024
                    * 1024,
            ),
    );
    {
        let engine = engine.clone();
        tokio::spawn(async move {
            let mut tick = tokio::time::interval(Duration::from_secs(1));
            loop {
                tick.tick().await;
                engine.sample_scaling();
            }
        });
    }
    log::info!("nzbvfs: prefetch concurrency {prefetch}, max window {prefetch_window_mib} MiB");
    log::info!(
        "nzbvfs: stream scheduling {} (NZBVFS_FAIR_SHARE={})",
        if fair_share {
            "fair share (WI-4497)"
        } else {
            "legacy per-stream cap"
        },
        fair_share as u8,
    );

    // WI-5868: pack the ready NZBs an older build stored plain. A few rows at
    // a time with a pause, so serving and the sync never wait on it long.
    {
        let catalogue = catalogue.clone();
        tokio::spawn(async move {
            let mut after = 0_i64;
            let mut packed = 0_usize;
            loop {
                let catalogue = catalogue.clone();
                match tokio::task::spawn_blocking(move || catalogue.ready_pack_batch(after, 4))
                    .await
                {
                    Ok(Ok(Some((rows, last)))) => {
                        let before = packed / 1000;
                        packed += rows;
                        after = last;
                        if packed / 1000 != before {
                            log::info!("catalogue: packed {packed} ready NZBs so far");
                        }
                    }
                    Ok(Ok(None)) => break,
                    Ok(Err(error)) => {
                        log::warn!("catalogue: packing ready NZBs stopped: {error}");
                        break;
                    }
                    Err(error) => {
                        log::warn!("catalogue: packing ready NZBs task failed: {error}");
                        break;
                    }
                }
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
            if packed > 0 {
                log::info!("catalogue: packed {packed} plain ready NZBs");
            }
        });
    }

    // WI-4509: keep the catalogue's WAL bounded. Checkpoint now and then.
    {
        let secs = env_u64("NZBVFS_WAL_CHECKPOINT_SECS", 300)?.max(1);
        let catalogue = catalogue.clone();
        tokio::spawn(async move {
            let mut tick = tokio::time::interval(Duration::from_secs(secs));
            tick.tick().await;
            loop {
                tick.tick().await;
                let catalogue = catalogue.clone();
                match tokio::task::spawn_blocking(move || catalogue.checkpoint_truncate()).await {
                    Ok(Ok(outcome)) if outcome.busy => {
                        log::warn!("catalogue: wal checkpoint blocked by a reader: {outcome:?}")
                    }
                    Ok(Ok(_)) => {}
                    Ok(Err(error)) => log::warn!("catalogue: wal checkpoint failed: {error}"),
                    Err(error) => log::warn!("catalogue: wal checkpoint task failed: {error}"),
                }
            }
        });
    }

    // Off unless NZBVFS_AUDIT=1. Its checks never use the prefetch budget.
    if env::var("NZBVFS_AUDIT").as_deref() == Ok("1") {
        // Background class yields to playback, so the auditor may use half
        // the pool by default.
        let audit_default = (servers.iter().map(|s| s.connections()).sum::<u32>() / 2).max(1);
        let cfg = AuditConfig {
            concurrency: (env_u32("NZBVFS_AUDIT_CONCURRENCY", audit_default)? as usize).max(1),
            rate_per_sec: env_u32("NZBVFS_AUDIT_RATE", 200)?.max(1),
            ..AuditConfig::default()
        };
        log::info!(
            "nzbvfs: playability audit on ({} in flight, {} checks/s)",
            cfg.concurrency,
            cfg.rate_per_sec
        );
        let backfill = env::var("NZBVFS_AUDIT_BACKFILL").as_deref() != Ok("0");
        let backfill_concurrency =
            (env_u32("NZBVFS_AUDIT_BACKFILL_CONCURRENCY", audit_default)? as usize).max(1);
        tokio::spawn(audit_loop(
            catalogue.clone(),
            source.clone(),
            cfg,
            backfill,
            backfill_concurrency,
        ));
    }

    let mountpoint = env::var_os("NZBVFS_MOUNT")
        .map(PathBuf::from)
        .or_else(|| fuse.mountpoint.clone())
        .or_else(|| no_fuse.then(|| PathBuf::from(HEADLESS_MOUNT_PATH)))
        .ok_or_else(|| {
            invalid("the `fuse` section has no `mountpoint` and NZBVFS_MOUNT is not set")
        })?;
    let mut mount_config = MountConfig::new(mountpoint);
    mount_config.uid = fuse.uid;
    mount_config.gid = fuse.gid;
    // FUSE tuning (WI-4488). Catalogue files are immutable, so their kernel
    // cache lifetime is long; directories keep the short default.
    mount_config.attr_ttl = Duration::from_secs(env_u64("NZBVFS_ATTR_TTL_SECS", 300)?);
    mount_config.dir_ttl = Duration::from_secs(env_u64("NZBVFS_DIR_TTL_SECS", 1)?);
    mount_config.threads = (env_u32("NZBVFS_FUSE_THREADS", 4)? as usize).max(1);
    mount_config.read_ahead_bytes = env_u32("NZBVFS_READAHEAD_KIB", 4096)?
        .max(4)
        .saturating_mul(1024);
    // `statfs` reports the store the mount actually consumes: the decoded
    // segments live in the cache, and the catalogue beside it when no cache is
    // configured. Left unset the mount would fall back to its parent directory,
    // which is not this filesystem's storage.
    mount_config.statfs_path = cache_dir_for_statfs.or_else(|| {
        catalogue_path
            .parent()
            .filter(|parent| !parent.as_os_str().is_empty())
            .map(Path::to_path_buf)
    });

    let sab = match setting("sab.api_key").filter(|key| !key.is_empty()) {
        Some(api_key) => {
            let complete_dir = absolute_complete_dir(&fuse.complete_dir);
            let mut service = SabService::new(
                SabConfig {
                    api_key,
                    complete_dir,
                    mount_path: mount_config.mount_path.clone(),
                    categories: categories(setting("sab.categories").unwrap_or_default()),
                    pool: PoolHealth {
                        servers: servers.len(),
                        state: if servers.is_empty() {
                            "unconfigured".into()
                        } else {
                            "configured".into()
                        },
                    },
                },
                catalogue.clone(),
                Arc::clone(&engine),
            );
            let pool_slots = servers
                .iter()
                .map(|s| s.connections() as usize)
                .sum::<usize>();
            service = service.with_settings(resolver.clone());
            if let Some(shared) = sync_snapshot.clone() {
                service = service.with_sync_view(Arc::new(move || {
                    shared
                        .read()
                        .ok()
                        .and_then(|g| g.clone())
                        .unwrap_or_default()
                }));
            }
            // The sync routes and the library import follow the master flag.
            // Off, they answer 404 and no import is wired.
            if let nzbvfs_sync::SyncConfig::On(_) = &sync_config {
                service = service.with_sync_enabled(true).with_sync_import(Arc::new(
                    sync_import::LibraryImport::new(sync_config.clone(), catalogue.clone()),
                ));
            }
            service = service.with_intake_concurrency(intake_concurrency(
                pool_slots,
                setting("intake.concurrency").as_deref(),
            ));
            service.spawn_recheck_drain(std::time::Duration::from_secs(30));
            if let Some(cache) = cache {
                service = service.with_cache_probe(Arc::new(move || {
                    let stats = cache.stats();
                    CacheHealth {
                        used_bytes: stats.used_bytes,
                        budget_bytes: cache.budget_bytes(),
                    }
                }));
            }
            let listen = setting("sab.listen").unwrap_or_else(|| "0.0.0.0:8080".into());
            let listener = TcpListener::bind(&listen).await.map_err(|error| {
                io::Error::other(format!("cannot bind the SAB API to {listen}: {error}"))
            })?;
            eprintln!("nzbvfs: SAB API listening on {listen}");
            Some((Arc::new(service), listener))
        }
        None => None,
    };

    // WI-5512 (ED-1), off unless NZBVFS_READY_URL is set: follow nzbvault's
    // Ready API into the catalogue's ready tree.
    let ready = nzbvfs_ready::config_from_env()?;
    let ready_api: Option<Arc<dyn nzbvfs_ready::ReadyApi>> =
        ready.as_ref().map(|ready| ready.api());

    // WI-6419, off unless NZBVFS_STREAM_FIRST=1: a requested or playing
    // stream's read-ahead goes ahead of background reads of the served tree.
    let streams = if env_flag("NZBVFS_STREAM_FIRST", false)? {
        let defaults = StreamFirstConfig::default();
        let config = StreamFirstConfig {
            new_window: Duration::from_secs(env_u64(
                "NZBVFS_STREAM_NEW_SECS",
                defaults.new_window.as_secs(),
            )?),
            sustained_bytes: env_u64(
                "NZBVFS_STREAM_SUSTAINED_MIB",
                defaults.sustained_bytes / (1024 * 1024),
            )? * 1024
                * 1024,
            scanners: scanner_addrs(&env::var("NZBVFS_STREAM_SCANNER_ADDRS").unwrap_or_default())?,
            ..defaults
        };
        if config.scanners.is_empty() {
            log::warn!(
                "nzbvfs: NZBVFS_STREAM_SCANNER_ADDRS unset: library analysis is only ranked \
                 behind a stream while Plex reports one playing"
            );
        }
        let board = Arc::new(StreamBoard::new(config));
        match ready.as_ref().and_then(|ready| ready.plex.clone()) {
            Some(plex) => {
                log::info!(
                    "nzbvfs: stream-first on, Plex sessions from {}",
                    plex.base_url
                );
                tokio::spawn(nzbvfs_ready::plex_sessions::watch(plex, board.clone()));
            }
            None => log::info!("nzbvfs: stream-first on, no Plex (NZBVFS_PLEX_URL unset)"),
        }
        Some(board)
    } else {
        None
    };

    // WI-4500 POC, off unless NZBVFS_HTTP_LISTEN is set: the same tree over
    // read-only HTTP/WebDAV for an rclone mount. FUSE below stays the default.
    if let Some(listen) = env::var("NZBVFS_HTTP_LISTEN")
        .ok()
        .filter(|listen| !listen.trim().is_empty())
    {
        // WI-5513 (ED-2): a ready path whose reads fail for good is reported
        // to nzbvault's /ready/feedback, once per slot and binding rev.
        let failures = ready_api.clone().map(|api| {
            Arc::new(nzbvfs_ready::ReadFeedback::new(api)) as Arc<dyn nzbvfs_http::ReadyFailureSink>
        });
        let addr = nzbvfs_http::start_from_env_with(
            catalogue.clone(),
            Arc::clone(&engine),
            listen.trim(),
            failures,
            streams,
        )
        .await?;
        eprintln!("nzbvfs: HTTP/WebDAV listening on {addr}");
    }

    if let (Some(ready), Some(api)) = (ready, ready_api) {
        let mut sync = nzbvfs_ready::ReadySync::new(
            catalogue.clone(),
            Arc::clone(&engine),
            api,
            ready.sync.clone(),
        );
        if let Some(plex) = ready.plex.clone() {
            eprintln!(
                "nzbvfs: Plex folder refresh to {} after {:?}",
                plex.base_url, plex.delay
            );
            let queue = Arc::new(nzbvfs_ready::RefreshQueue::from_config(plex.clone()));
            tokio::spawn(Arc::clone(&queue).run(std::time::Duration::from_secs(5)));
            let reconcile = nzbvfs_ready::ReconcileConfig::from_env()?;
            if !reconcile.interval.is_zero() {
                eprintln!(
                    "nzbvfs: Plex reconcile every {:?}, {} folders per pass",
                    reconcile.interval, reconcile.batch
                );
                let reconciler = Arc::new(nzbvfs_ready::Reconciler::from_config(
                    plex.clone(),
                    reconcile,
                    Arc::clone(&queue),
                ));
                tokio::spawn(reconciler.run(catalogue.clone()));
            }
            sync = sync.with_refresh(queue);
        }
        let sync = Arc::new(sync);
        eprintln!(
            "nzbvfs: ready intake from {} every {:?}",
            ready.url, ready.interval
        );
        tokio::spawn(sync.run(ready.interval));
    }

    if no_fuse {
        eprintln!("nzbvfs: NZBVFS_NO_FUSE set: serving headless, no FUSE mount");
        match sab {
            Some((service, listener)) => {
                tokio::select! {
                    result = service.serve(listener) => result?,
                    result = shutdown_signal() => result?,
                }
            }
            None => shutdown_signal().await?,
        }
        eprintln!("nzbvfs: shutting down");
        return Ok(());
    }

    eprintln!(
        "nzbvfs: mounting {} with complete_dir {} from {}",
        mount_config.mount_path.display(),
        fuse.complete_dir.display(),
        catalogue_path.display(),
    );
    let mount_handle = tokio::runtime::Handle::current();
    match sab {
        Some((service, listener)) => {
            // Whichever half finishes first ends the process. The mount ends
            // on SIGTERM/SIGINT (its watcher unmounts first), so returning here
            // drops the SAB server and the process exits; if the server ends
            // unexpectedly the mount's `auto_unmount` cleans up on exit.
            let serving = async move { service.serve(listener).await };
            tokio::select! {
                result = mount(catalogue, engine, mount_config, mount_handle) => result?,
                result = serving => result?,
            }
        }
        None => mount(catalogue, engine, mount_config, mount_handle).await?,
    }
    Ok(())
}

/// Headless defaults: SAB still reports a complete_dir and mount path, though
/// nothing is mounted there.
const HEADLESS_COMPLETE_DIR: &str = "complete";
const HEADLESS_MOUNT_PATH: &str = "/mnt/nzbvfs";

/// Headless mode must serve something: the HTTP/WebDAV listener or the SAB API.
fn check_headless_outputs(no_fuse: bool, http_listen: bool, api_key: bool) -> io::Result<()> {
    if no_fuse && !http_listen && !api_key {
        return Err(invalid(
            "NZBVFS_NO_FUSE is set but neither NZBVFS_HTTP_LISTEN nor NZBVFS_API_KEY is: nothing to serve",
        ));
    }
    Ok(())
}

/// Resolve on SIGTERM or SIGINT.
async fn shutdown_signal() -> io::Result<()> {
    use tokio::signal::unix::{SignalKind, signal};
    let mut term = signal(SignalKind::terminate())?;
    let mut int = signal(SignalKind::interrupt())?;
    tokio::select! {
        _ = term.recv() => {}
        _ = int.recv() => {}
    }
    Ok(())
}

/// Apply the GUI's value rules to the resolved mount and listen values, so a
/// bad env or config value fails at start-up naming the key, never the value.
fn validate_startup_paths(
    mountpoint: Option<&std::path::Path>,
    complete_dir: Option<&std::path::Path>,
    listen: Option<&str>,
) -> io::Result<()> {
    use nzbvfs_catalog::rules;
    if let Some(path) = mountpoint {
        rules::check_path("mount.path", &path.to_string_lossy()).map_err(invalid)?;
    }
    if let Some(dir) = complete_dir {
        rules::normalize_complete_dir("mount.complete_dir", &dir.to_string_lossy())
            .map_err(invalid)?;
    }
    if let Some(listen) = listen {
        rules::check_listen("sab.listen", listen).map_err(invalid)?;
    }
    Ok(())
}

/// `complete_dir` is a path on the mount; SAB reports it rooted.
fn absolute_complete_dir(dir: &std::path::Path) -> String {
    let path = if dir.is_absolute() {
        dir.to_path_buf()
    } else {
        std::path::Path::new("/").join(dir)
    };
    path.to_string_lossy().into_owned()
}

/// `tv,movies` or `tv:tv,movies:films`. `*` is always present with no
/// subdirectory, which is SAB's own default category.
fn categories(spec: String) -> Vec<Category> {
    let mut out = vec![Category::new("*", "")];
    for entry in spec
        .split(',')
        .map(str::trim)
        .filter(|entry| !entry.is_empty())
    {
        let (name, dir) = match entry.split_once(':') {
            Some((name, dir)) => (name.trim(), dir.trim()),
            None => (entry, entry),
        };
        if name.is_empty() || name == "*" || out.iter().any(|c| c.name == name) {
            continue;
        }
        out.push(Category::new(name, dir));
    }
    out
}

/// Direct provider mode is on when `NZBVFS_USENET_SERVERS` is set and
/// `NZBVFS_USENET_SERVERS_VIA_PROXY` is not (WI-4522).
fn direct_mode_from_env() -> bool {
    let set = |name: &str| env::var(name).is_ok_and(|value| !value.trim().is_empty());
    direct_mode(
        set("NZBVFS_USENET_SERVERS"),
        set("NZBVFS_USENET_SERVERS_VIA_PROXY"),
    )
}

fn direct_mode(servers_set: bool, via_proxy: bool) -> bool {
    servers_set && !via_proxy
}

fn atlas_servers(endpoints: &[ServerEndpoint]) -> Vec<UsenetServer> {
    endpoints
        .iter()
        .map(|endpoint| {
            let mut server = UsenetServer::new(
                &endpoint.host,
                &endpoint.username,
                &endpoint.password,
                endpoint.port,
            );
            server.ssl = endpoint.ssl;
            server.connections = endpoint.connections;
            server.priority = endpoint.priority;
            server.compress = endpoint.compress;
            server.index = endpoint.index;
            server.key = endpoint.key.clone();
            server.fallback = endpoint.fallback;
            server
        })
        .collect()
}

/// Overlay the `provider.*` settings on the first configured server,
/// creating it when the config file has none.
fn apply_provider_settings(
    servers: &mut Vec<ServerEndpoint>,
    setting: &dyn Fn(&str) -> Option<String>,
) -> io::Result<()> {
    let Some(host) = setting("provider.host") else {
        return Ok(());
    };
    let number = |key: &str| -> io::Result<Option<u64>> {
        setting(key)
            .map(|v| {
                v.parse::<u64>()
                    .map_err(|_| invalid(format!("{key}: not a number")))
            })
            .transpose()
    };
    if servers.is_empty() {
        servers.push(ServerEndpoint {
            host: host.clone(),
            port: 563,
            username: String::new(),
            password: String::new(),
            ssl: None,
            connections: None,
            priority: default_priority(),
            compress: None,
            index: None,
            key: None,
            fallback: None,
        });
    }
    let first = &mut servers[0];
    first.host = host;
    if let Some(port) = number("provider.port")? {
        first.port = u16::try_from(port).map_err(|_| invalid("provider.port: out of range"))?;
    }
    if let Some(user) = setting("provider.username") {
        first.username = user;
    }
    if let Some(password) = setting("provider.password") {
        first.password = password;
    }
    if let Some(ssl) = setting("provider.ssl").as_deref().and_then(parse_flag) {
        first.ssl = Some(ssl);
    }
    if let Some(connections) = number("provider.connections")? {
        first.connections = Some(connections as u32);
    }
    Ok(())
}

fn invalid(message: impl Into<String>) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidInput, message.into())
}

/// A boolean env var: 1/true/on/yes or 0/false/off/no (any case); unset is `default`.
fn env_flag(name: &str, default: bool) -> io::Result<bool> {
    match env::var(name) {
        Ok(value) => parse_flag(&value).ok_or_else(|| {
            invalid(format!(
                "{name}: expected 1/0, true/false, on/off or yes/no"
            ))
        }),
        Err(_) => Ok(default),
    }
}

fn parse_flag(value: &str) -> Option<bool> {
    match value.trim().to_ascii_lowercase().as_str() {
        "1" | "true" | "on" | "yes" => Some(true),
        "0" | "false" | "off" | "no" | "" => Some(false),
        _ => None,
    }
}

fn env_u32(name: &str, default: u32) -> io::Result<u32> {
    match env::var(name) {
        Ok(value) => value
            .trim()
            .parse()
            .map_err(|error| invalid(format!("{name}: {error}"))),
        Err(_) => Ok(default),
    }
}

fn env_f64(name: &str, default: f64) -> io::Result<f64> {
    match env::var(name) {
        Ok(value) => match value.trim().parse::<f64>() {
            Ok(v) if v.is_finite() && v >= 0.0 => Ok(v),
            _ => Err(invalid(format!("{name}: expected a number >= 0"))),
        },
        Err(_) => Ok(default),
    }
}

/// Parse `NZBVFS_STREAM_SCANNER_ADDRS`: comma-separated IP addresses.
fn scanner_addrs(value: &str) -> io::Result<Vec<std::net::IpAddr>> {
    value
        .split(',')
        .map(str::trim)
        .filter(|part| !part.is_empty())
        .map(|part| {
            part.parse().map_err(|_| {
                invalid(format!(
                    "NZBVFS_STREAM_SCANNER_ADDRS: `{part}` is not an IP address"
                ))
            })
        })
        .collect()
}

fn env_u64(name: &str, default: u64) -> io::Result<u64> {
    match env::var(name) {
        Ok(value) => value
            .trim()
            .parse()
            .map_err(|error| invalid(format!("{name}: {error}"))),
        Err(_) => Ok(default),
    }
}

#[cfg(test)]
mod nntp_client_tests {
    use super::NntpClient;

    #[test]
    fn the_client_selector_defaults_to_atlas_and_rejects_unknown_values() {
        assert_eq!(NntpClient::parse("").unwrap(), NntpClient::Atlas);
        assert_eq!(NntpClient::parse("atlas").unwrap(), NntpClient::Atlas);
        assert_eq!(NntpClient::parse(" A4F ").unwrap(), NntpClient::A4f);
        assert_eq!(NntpClient::parse("NZB-NNTP").unwrap(), NntpClient::NzbNntp);
        // WI-4522: direct mode needs the servers and no proxy marker.
        assert!(super::direct_mode(true, false));
        assert!(!super::direct_mode(true, true));
        assert!(!super::direct_mode(false, false));
        assert!(NntpClient::parse("bogus").is_err());
    }
}

#[cfg(test)]
mod tests {
    #[test]
    fn startup_validation_names_the_key_not_the_value() {
        use std::path::Path;
        let ok = super::validate_startup_paths(
            Some(Path::new("/mnt/nzbvfs")),
            Some(Path::new("/mnt/nzbvfs/complete")),
            Some("0.0.0.0:8080"),
        );
        assert!(ok.is_ok());
        assert!(super::validate_startup_paths(None, Some(Path::new("complete")), None).is_ok());
        let e = super::validate_startup_paths(Some(Path::new("rel/secret")), None, None)
            .unwrap_err()
            .to_string();
        assert!(e.contains("mount.path") && !e.contains("secret"), "{e}");
        let e = super::validate_startup_paths(None, Some(Path::new("/")), None)
            .unwrap_err()
            .to_string();
        assert!(e.contains("mount.complete_dir") && !e.contains('/'), "{e}");
        let e = super::validate_startup_paths(None, None, Some("hostsecret"))
            .unwrap_err()
            .to_string();
        assert!(e.contains("sab.listen") && !e.contains("hostsecret"), "{e}");
    }

    use super::parse_flag;

    #[test]
    fn headless_mode_needs_http_or_sab() {
        use super::check_headless_outputs;
        // Off: unchanged behaviour whatever else is set.
        assert!(check_headless_outputs(false, false, false).is_ok());
        assert!(check_headless_outputs(true, true, false).is_ok());
        assert!(check_headless_outputs(true, false, true).is_ok());
        let e = check_headless_outputs(true, false, false)
            .unwrap_err()
            .to_string();
        assert!(
            e.contains("NZBVFS_HTTP_LISTEN") && e.contains("NZBVFS_API_KEY"),
            "{e}"
        );
    }

    #[test]
    fn no_fuse_flag_accepts_truthy_values() {
        for on in ["1", "true", "TRUE", "yes", "Yes"] {
            assert_eq!(parse_flag(on), Some(true), "{on}");
        }
    }

    #[test]
    fn config_loads_without_a_fuse_section() {
        let config: super::Config = serde_json::from_str(
            r#"{"usenet":{"servers":[{"host":"h","port":563,"username":"u","password":"p","key":"k"}]}}"#,
        )
        .unwrap();
        assert!(config.fuse.is_none());
        assert_eq!(config.usenet.servers.len(), 1);
    }

    #[test]
    fn fair_share_flag_parses() {
        for on in ["1", "true", "ON", " yes "] {
            assert_eq!(parse_flag(on), Some(true), "{on}");
        }
        for off in ["0", "false", "off", "No", ""] {
            assert_eq!(parse_flag(off), Some(false), "{off}");
        }
        assert_eq!(parse_flag("maybe"), None);
    }
}

/// How many STATs intake keeps in flight: `NZBVFS_INTAKE_CONCURRENCY` when it
/// parses to a positive number, else a small share of the pool,
/// `min(64, slots / 4)`, at least 1.
fn intake_concurrency(pool_slots: usize, configured: Option<&str>) -> usize {
    configured
        .and_then(|v| v.trim().parse::<usize>().ok())
        .filter(|&n| n > 0)
        .unwrap_or_else(|| (pool_slots / 4).clamp(1, 64))
}

#[cfg(test)]
mod intake_concurrency_tests {
    use super::intake_concurrency;

    #[test]
    fn defaults_to_a_small_share_of_the_pool() {
        assert_eq!(intake_concurrency(100, None), 25);
        assert_eq!(intake_concurrency(1000, None), 64);
        assert_eq!(intake_concurrency(20, None), 5);
        assert_eq!(intake_concurrency(2, None), 1);
    }

    #[test]
    fn the_variable_overrides_and_bad_values_fall_back() {
        assert_eq!(intake_concurrency(100, Some("3")), 3);
        assert_eq!(intake_concurrency(100, Some("0")), 25);
        assert_eq!(intake_concurrency(100, Some("x")), 25);
    }
}
