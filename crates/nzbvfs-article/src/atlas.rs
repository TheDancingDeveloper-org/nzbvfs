use std::sync::Arc;
use std::time::Duration;

use atlas::config::UsenetServer;
use atlas::nntp::{BackgroundBody, BackgroundRead, NntpError, Pool, says_absent};

use crate::Presence;
use crate::budget::{BudgetPermit, IdleSockets, SocketBudget};
use crate::error::ArticleError;
use crate::metrics::{ArticleMetrics, Metrics};
use crate::miss::{Clock, MissCache, SystemClock};
use crate::telemetry::{Client, Phase, ProviderOutcome};
use crate::yenc::{Decoded, decode_article};

/// An advisory description of the article the caller expects. The NZB's
/// `bytes=` attribute is the encoded size; it bounds the body read, while the
/// yEnc extents still decide what the bytes mean.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct SizeHint {
    pub encoded_bytes: Option<u64>,
    pub decoded_bytes: Option<u64>,
}

impl SizeHint {
    pub const fn encoded(bytes: u64) -> Self {
        SizeHint {
            encoded_bytes: Some(bytes),
            decoded_bytes: None,
        }
    }

    pub const fn both(encoded: u64, decoded: u64) -> Self {
        SizeHint {
            encoded_bytes: Some(encoded),
            decoded_bytes: Some(decoded),
        }
    }
}

/// Timeouts, the per-article sanity bound and the miss-cache lifetime.
#[derive(Clone, Debug)]
pub struct SourceConfig {
    /// Per connect and per socket read, handed to Atlas.
    pub connect_timeout: Duration,
    /// The whole of one BODY, handed to Atlas.
    pub body_deadline: Duration,
    /// How long a `(message-id, server)` miss is remembered.
    pub miss_ttl: Duration,
    /// The clock the miss cache's TTL is measured on. Default: the wall
    /// clock. Tests inject a clock they control.
    pub clock: Arc<dyn Clock>,
    /// A single article's decoded length. An extent beyond this is refused,
    /// never allocated. Default: 2 GiB.
    pub max_article_bytes: u64,
    /// The encoded body read cap. The hint lowers it; it is never raised
    /// above this.
    pub max_body_bytes: usize,
}

impl Default for SourceConfig {
    fn default() -> Self {
        SourceConfig {
            connect_timeout: Duration::from_secs(30),
            body_deadline: Duration::from_secs(60),
            miss_ttl: Duration::from_secs(300),
            clock: Arc::new(SystemClock),
            max_article_bytes: 2 * 1024 * 1024 * 1024,
            max_body_bytes: 64 * 1024 * 1024,
        }
    }
}

struct Server {
    priority: i64,
    label: String,
    pool: Arc<Pool>,
}

/// WI-5520: a one-server Atlas pool's sockets, as the budget sees them.
struct PoolSockets(Arc<Pool>);

impl IdleSockets for PoolSockets {
    fn open(&self) -> usize {
        self.0.server_stats().first().map_or(0, |stat| stat.open)
    }

    fn close_idle(&self) {
        // Drops the idle connections only; a lease in use goes back to the
        // pool (and is closed on the next trim) when its request finishes.
        self.0.disconnect();
    }
}

enum Attempt {
    Decoded(Decoded),
    Missing,
    Failed(ArticleError),
}

/// One server's answer to a STAT, before the answers are combined.
enum Probe {
    Present,
    Missing,
    Unknown(ArticleError),
}

/// An [`crate::ArticleSource`] over one Atlas pool per configured provider.
///
/// Servers are tried by ascending `priority` (ties keep configuration order).
/// On a priority-0 fetch miss, try the first priority-1 server once before
/// resuming that order. This lets a separate backbone answer before peers
/// with the same retention are exhausted. STAT keeps strict priority order.
/// A server that says it has not got the article is remembered in the miss
/// cache and skipped until the TTL passes. A corrupt article is also recorded
/// as a miss: a CRC mismatch is not data, and another provider may have a good
/// copy.
pub struct AtlasArticleSource {
    servers: Vec<Server>,
    config: SourceConfig,
    misses: MissCache,
    metrics: ArticleMetrics,
    /// WI-5520: the connection budget every request asks first, if any.
    budget: Option<Arc<SocketBudget>>,
}

impl AtlasArticleSource {
    pub fn new(servers: &[UsenetServer]) -> Self {
        Self::with_config(servers, SourceConfig::default())
    }

    pub fn with_config(servers: &[UsenetServer], config: SourceConfig) -> Self {
        let mut ordered = servers.to_vec();
        ordered.sort_by_key(|server| server.priority);

        let pools: Vec<Server> = ordered
            .into_iter()
            .map(|server| {
                let label = server_label(&server);
                let pool = Pool::new(std::slice::from_ref(&server))
                    .with_timeout(config.connect_timeout)
                    .with_deadlines(config.body_deadline, config.body_deadline)
                    // Atlas's `BODY` path yEnc-decodes for us, which would
                    // throw the `=ypart` extents away. Read the ARTICLE raw
                    // and decode it here instead; a zero patience queues for
                    // a connection like any live request rather than waiting
                    // for the background path's idle-server condition.
                    .with_body_patience(Duration::ZERO)
                    .with_body_tries(config.body_deadline, 0);
                Server {
                    priority: server.priority,
                    label,
                    pool: Arc::new(pool),
                }
            })
            .collect();

        AtlasArticleSource {
            servers: pools,
            misses: MissCache::with_clock(config.miss_ttl, config.clock.clone()),
            config,
            metrics: ArticleMetrics::default(),
            budget: None,
        }
    }

    /// WI-5520: put every server under `budget`. Each request then waits for
    /// a permit from its server's gate, so the sockets in use per server stay
    /// at or below the grant, and idle sockets above a falling grant are
    /// closed. The server's configured connections are the ceiling.
    pub fn with_budget(mut self, budget: Arc<SocketBudget>) -> Self {
        for server in &self.servers {
            let ceiling = server.pool.connections(0);
            budget.register(
                &server.label,
                ceiling,
                Some(Arc::new(PoolSockets(server.pool.clone())) as Arc<dyn IdleSockets>),
            );
        }
        self.budget = Some(budget);
        self
    }

    /// The labels the servers are known by (the budget's server ids).
    pub fn server_labels(&self) -> Vec<String> {
        self.servers.iter().map(|s| s.label.clone()).collect()
    }

    async fn permit(&self, server: &Server) -> Option<BudgetPermit> {
        match &self.budget {
            Some(budget) => {
                budget
                    .acquire(&server.label, crate::priority::current_class())
                    .await
            }
            None => None,
        }
    }

    pub fn metrics(&self) -> Metrics {
        self.metrics.snapshot()
    }

    fn body_cap(&self, hint: SizeHint) -> usize {
        let max = self.config.max_body_bytes.max(1) as u64;
        match hint.encoded_bytes.filter(|bytes| *bytes > 0) {
            Some(encoded) => encoded.saturating_mul(3).saturating_add(64 * 1024).min(max) as usize,
            None => max as usize,
        }
    }

    async fn attempt(&self, server: &Server, id: &crate::MessageId, max_body: usize) -> Attempt {
        let permit = self.permit(server).await;
        let read = server
            .pool
            .background_read(id.as_str(), max_body, BackgroundRead::Raw)
            .await;
        // The connection is back in the pool: give the socket back before
        // decoding, so a waiting request can use it.
        drop(permit);
        match read {
            Ok(BackgroundBody::Body(raw)) => {
                let decode = std::time::Instant::now();
                let decoded = decode_article(article_body(&raw), self.config.max_article_bytes);
                crate::telemetry::global().phase(Phase::Decode, decode.elapsed());
                match decoded {
                    Ok(decoded) => Attempt::Decoded(decoded),
                    Err(error) => Attempt::Failed(error),
                }
            }
            Ok(BackgroundBody::Missing) => Attempt::Missing,
            Ok(BackgroundBody::TooBig) => Attempt::Failed(ArticleError::Protocol {
                detail: format!(
                    "article body from {} exceeds the {max_body}-byte fetch cap",
                    server.label
                ),
            }),
            Err(error) if says_absent(&error) => Attempt::Missing,
            Err(error) => Attempt::Failed(classify(&error, &server.label)),
        }
    }

    fn record_miss(&self, id: &crate::MessageId, server: &str) {
        self.metrics.inc_miss();
        self.misses.insert(id, server);
    }
}

/// `BackgroundRead::Raw` is a whole ARTICLE: headers, a blank line, then the
/// dot-unstuffed body, every line ending in `\n`. `nntmux-yenc` wants the body
/// alone. Without a separator the whole reply is handed over so the decoder
/// reports the missing frame rather than us guessing.
pub(crate) fn article_body(raw: &[u8]) -> &[u8] {
    match raw.windows(2).position(|window| window == b"\n\n") {
        Some(blank) => &raw[blank + 2..],
        None => raw,
    }
}

impl crate::ArticleSource for AtlasArticleSource {
    async fn fetch(&self, id: &crate::MessageId, hint: SizeHint) -> Result<Decoded, ArticleError> {
        let telemetry = crate::telemetry::global();
        let _inflight = telemetry.fetch_started(Client::Atlas);
        let started = std::time::Instant::now();
        let result = self.fetch_inner(id, hint).await;
        match &result {
            Ok(decoded) => telemetry.fetch_succeeded(
                Client::Atlas,
                decoded.data.len() as u64,
                started.elapsed(),
            ),
            Err(_) => telemetry.fetch_failed(Client::Atlas, started.elapsed()),
        }
        result
    }

    async fn exists(&self, id: &crate::MessageId) -> Presence {
        if self.servers.is_empty() {
            return Presence::Unknown(ArticleError::Protocol {
                detail: "no NNTP servers configured".into(),
            });
        }

        // STAT keeps strict priority order, one server at a time.
        // Atlas's STAT over a single-server pool answers for that server
        // only, and the public API does not say which server answered, so
        // the list of servers tried is built here.
        //
        // The miss cache is neither read nor written: a probe must reflect
        // the provider now, and a probe is not a playback miss.
        let mut tried = Vec::with_capacity(self.servers.len());
        let mut unknown: Option<ArticleError> = None;
        for server in &self.servers {
            tried.push(server.label.clone());
            match self.probe(server, id).await {
                Probe::Present => return Presence::Present,
                Probe::Missing => {}
                Probe::Unknown(error) => {
                    unknown.get_or_insert(error);
                }
            }
        }

        // A server that could not be asked does not make the article missing,
        // even when every other server said it is not there.
        match unknown {
            Some(error) => Presence::Unknown(error),
            None => Presence::Missing { tried },
        }
    }
}

impl AtlasArticleSource {
    async fn probe(&self, server: &Server, id: &crate::MessageId) -> Probe {
        // STAT transfers no body, so the byte cap does not apply; zero says so.
        let _permit = self.permit(server).await;
        match server
            .pool
            .background_read(id.as_str(), 0, BackgroundRead::Stat)
            .await
        {
            Ok(BackgroundBody::Body(_)) => Probe::Present,
            Ok(BackgroundBody::Missing) => Probe::Missing,
            Ok(BackgroundBody::TooBig) => Probe::Unknown(ArticleError::Protocol {
                detail: format!("{}: STAT answered with an unexpected body", server.label),
            }),
            Err(error) if says_absent(&error) => Probe::Missing,
            Err(error) => Probe::Unknown(classify(&error, &server.label)),
        }
    }

    async fn fetch_inner(
        &self,
        id: &crate::MessageId,
        hint: SizeHint,
    ) -> Result<Decoded, ArticleError> {
        self.metrics.inc_fetch();

        if self.servers.is_empty() {
            return Err(ArticleError::Protocol {
                detail: "no NNTP servers configured".into(),
            });
        }

        let max_body = self.body_cap(hint);
        let mut considered = Vec::with_capacity(self.servers.len());
        let mut terminal: Option<ArticleError> = None;
        let mut contacts = 0usize;
        let mut any_failure = false;

        let mut order: Vec<_> = self.servers.iter().collect();
        let mut promoted = false;
        for i in 0..order.len() {
            let server = order[i];
            let mut promote_fallback = || {
                if server.priority == 0 && !promoted {
                    promoted = true;
                    let remaining = &mut order[i + 1..];
                    if let Some(index) = remaining.iter().position(|s| s.priority == 1) {
                        remaining[..=index].rotate_right(1);
                    }
                }
            };
            considered.push(server.label.clone());

            if self.misses.is_missing(id, &server.label) {
                self.metrics.inc_miss_cache_hit();
                any_failure = true;
                promote_fallback();
                continue;
            }

            contacts += 1;
            if contacts > 1 {
                self.metrics.inc_retry();
            }

            let attempt = self.attempt(server, id, max_body).await;
            let outcome = match &attempt {
                Attempt::Decoded(_) => ProviderOutcome::Ok,
                Attempt::Missing => ProviderOutcome::Missing,
                Attempt::Failed(_) => ProviderOutcome::Failed,
            };
            crate::telemetry::global().provider_attempt(&server.label, outcome);
            match attempt {
                Attempt::Decoded(decoded) => {
                    if any_failure {
                        self.metrics.inc_failover();
                    }
                    return Ok(decoded);
                }
                Attempt::Missing => {
                    promote_fallback();
                    any_failure = true;
                    self.record_miss(id, &server.label);
                }
                Attempt::Failed(error) => {
                    any_failure = true;
                    if matches!(&error, ArticleError::Corrupt { .. }) {
                        self.record_miss(id, &server.label);
                    }
                    if terminal.is_none() {
                        terminal = Some(error);
                    }
                }
            }
        }

        Err(terminal.unwrap_or(ArticleError::Missing { tried: considered }))
    }
}

fn server_label(server: &UsenetServer) -> String {
    server
        .key
        .clone()
        .unwrap_or_else(|| format!("{}:{}", server.host, server.port))
}

fn classify(error: &NntpError, server: &str) -> ArticleError {
    if is_auth(error) {
        ArticleError::Auth
    } else if is_transient(error) || is_busy_reply(error) {
        ArticleError::Timeout
    } else {
        ArticleError::Protocol {
            detail: format!("{server}: {error}"),
        }
    }
}

fn is_auth(error: &NntpError) -> bool {
    match error {
        NntpError::Reply { code, message } => match code {
            381 | 480 | 481 | 482 => true,
            502 => {
                let message = message.to_ascii_lowercase();
                [
                    "auth",
                    "login",
                    "password",
                    "credential",
                    "denied",
                    "unauthorized",
                    "not authorized",
                ]
                .iter()
                .any(|word| message.contains(word))
            }
            _ => false,
        },
        _ => false,
    }
}

/// A server (or a proxy in front of one) that is out of connections or
/// buffers answers 503, or 502 without an auth complaint. The article is not
/// absent and the reply is not malformed: ask again later.
fn is_busy_reply(error: &NntpError) -> bool {
    matches!(error.code(), Some(502 | 503)) && !is_auth(error)
}

/// A failure that may pass if the same server is asked again later. Atlas
/// reports a resting server as `ConnectionRefused`, and a dropped connection
/// as `UnexpectedEof`; both belong in this bucket.
fn is_transient(error: &NntpError) -> bool {
    error.is_timeout()
        || error.is_closed()
        || error.is_temporary()
        || matches!(
            error,
            NntpError::Io(io) if io.kind() == std::io::ErrorKind::ConnectionRefused
        )
}
