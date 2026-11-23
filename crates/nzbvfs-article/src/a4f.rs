//! An [`crate::ArticleSource`] over RustyGet's NNTP client (`a4f-nntp`),
//! selected with `NZBVFS_NNTP_CLIENT=a4f` (WI-4493).
//!
//! It mirrors [`crate::AtlasArticleSource`]: one pool per provider, tried by
//! ascending `priority`, the same miss cache, the same counters and the same
//! error mapping, so the two are interchangeable behind the trait and an A/B
//! run compares the clients rather than two behaviours.
//!
//! What differs is the transport. `a4f-nntp` sends one BODY per round trip per
//! connection and decodes with its own SIMD yEnc decoder, so throughput comes
//! from the connection count (`connections`), and the decode happens inside
//! the pool: the yEnc framing is not handed back, which is why `crc_ok` is
//! `None` and a CRC mismatch carries no checksum values.

use std::time::Instant;

use a4f_nntp::{
    Error as A4fError, FetchOptions, Limits, Pool, PoolConfig, Presence as A4fPresence,
    ServerConfig, TlsMode,
};
use atlas::config::UsenetServer;
use bytes::Bytes;

use crate::Presence;
use crate::atlas::{SizeHint, SourceConfig};
use crate::error::ArticleError;
use crate::metrics::{ArticleMetrics, Metrics};
use crate::miss::MissCache;
use crate::telemetry::{Client, ProviderOutcome};
use crate::yenc::{Decoded, YencMeta};

struct Server {
    label: String,
    pool: Pool,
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

/// An [`crate::ArticleSource`] over one `a4f-nntp` pool per configured
/// provider. See the module notes.
pub struct A4fArticleSource {
    servers: Vec<Server>,
    config: SourceConfig,
    misses: MissCache,
    metrics: ArticleMetrics,
}

impl A4fArticleSource {
    pub fn new(servers: &[UsenetServer]) -> Self {
        Self::with_config(servers, SourceConfig::default())
    }

    pub fn with_config(servers: &[UsenetServer], config: SourceConfig) -> Self {
        let mut ordered = servers.to_vec();
        ordered.sort_by_key(|server| server.priority);

        let servers = ordered
            .iter()
            .filter_map(|server| {
                let label = server_label(server);
                let pool = Pool::new(PoolConfig {
                    servers: vec![server_config(server, &label, &config)],
                    limits: Limits {
                        max_body_bytes: config.max_body_bytes.max(1) as u64,
                        max_decoded_bytes: config.max_article_bytes,
                        article_timeout: config.body_deadline,
                    },
                })
                .ok()?;
                Some(Server { label, pool })
            })
            .collect();

        A4fArticleSource {
            servers,
            misses: MissCache::new(config.miss_ttl),
            config,
            metrics: ArticleMetrics::default(),
        }
    }

    pub fn metrics(&self) -> Metrics {
        self.metrics.snapshot()
    }

    fn body_cap(&self, hint: SizeHint) -> u64 {
        let max = self.config.max_body_bytes.max(1) as u64;
        match hint.encoded_bytes.filter(|bytes| *bytes > 0) {
            Some(encoded) => encoded.saturating_mul(3).saturating_add(64 * 1024).min(max),
            None => max,
        }
    }

    async fn attempt(&self, server: &Server, id: &crate::MessageId, max_body: u64) -> Attempt {
        let options = FetchOptions {
            cancel: None,
            max_body_bytes: Some(max_body),
            timeout: Some(self.config.body_deadline),
        };
        match server.pool.fetch_with(id.as_str(), &options).await {
            Ok(article) => Attempt::Decoded(to_decoded(article)),
            Err(A4fError::NotFound) => Attempt::Missing,
            Err(A4fError::TooLarge { .. }) => Attempt::Failed(ArticleError::Protocol {
                detail: format!(
                    "article body from {} exceeds the {max_body}-byte fetch cap",
                    server.label
                ),
            }),
            Err(error) => Attempt::Failed(classify(&error, &server.label)),
        }
    }

    fn record_miss(&self, id: &crate::MessageId, server: &str) {
        self.metrics.inc_miss();
        self.misses.insert(id, server);
    }

    async fn probe(&self, server: &Server, id: &crate::MessageId) -> Probe {
        let options = FetchOptions {
            timeout: Some(self.config.body_deadline),
            ..Default::default()
        };
        match server.pool.exists_with(id.as_str(), &options).await {
            Ok(A4fPresence::Present) => Probe::Present,
            Ok(A4fPresence::Absent) => Probe::Missing,
            Ok(A4fPresence::Unknown) => Probe::Unknown(ArticleError::Timeout),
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

        for server in &self.servers {
            considered.push(server.label.clone());

            if self.misses.is_missing(id, &server.label) {
                self.metrics.inc_miss_cache_hit();
                any_failure = true;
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

impl crate::ArticleSource for A4fArticleSource {
    async fn fetch(&self, id: &crate::MessageId, hint: SizeHint) -> Result<Decoded, ArticleError> {
        let telemetry = crate::telemetry::global();
        let _inflight = telemetry.fetch_started(Client::A4f);
        let started = Instant::now();
        let result = self.fetch_inner(id, hint).await;
        match &result {
            Ok(decoded) => {
                telemetry.fetch_succeeded(Client::A4f, decoded.data.len() as u64, started.elapsed())
            }
            Err(_) => telemetry.fetch_failed(Client::A4f, started.elapsed()),
        }
        result
    }

    async fn exists(&self, id: &crate::MessageId) -> Presence {
        if self.servers.is_empty() {
            return Presence::Unknown(ArticleError::Protocol {
                detail: "no NNTP servers configured".into(),
            });
        }

        // Same order and rules as the Atlas source: one server at a time in
        // priority order, the miss cache neither read nor written, and a
        // server that could not be asked never turns "absent" into "missing".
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
        match unknown {
            Some(error) => Presence::Unknown(error),
            None => Presence::Missing { tried },
        }
    }
}

fn server_label(server: &UsenetServer) -> String {
    server
        .key
        .clone()
        .unwrap_or_else(|| format!("{}:{}", server.host, server.port))
}

/// `connections` becomes `max_connections`; the connect and per-read timeouts
/// are the source's `connect_timeout`.
fn server_config(server: &UsenetServer, label: &str, config: &SourceConfig) -> ServerConfig {
    let mut out = ServerConfig::new(server.host.clone())
        .with_port(server.port)
        .with_tls(if server.use_ssl() {
            TlsMode::Rustls
        } else {
            TlsMode::None
        })
        .with_max_connections(server.connections() as usize);
    out.name = label.to_string();
    if !server.username.is_empty() {
        out.username = Some(server.username.clone());
        out.password = Some(server.password.clone());
    }
    out.connect_timeout = config.connect_timeout;
    out.io_timeout = config.connect_timeout;
    out.level = u32::try_from(server.priority.max(0)).unwrap_or(u32::MAX);
    out
}

fn to_decoded(article: a4f_nntp::Decoded) -> Decoded {
    let length = article.data.len() as u64;
    Decoded {
        begin: article.offset,
        end: article.offset.saturating_add(length),
        data: Bytes::from(article.data),
        crc_ok: None,
        meta: YencMeta {
            name: Some(article.filename).filter(|name| !name.is_empty()),
            header_size: Some(article.file_size).filter(|size| *size > 0),
            ..Default::default()
        },
    }
}

/// The same buckets as the Atlas path: a 430 is handled before this is called,
/// so what is left is a bad copy, a transient failure, or a refused login.
fn classify(error: &A4fError, server: &str) -> ArticleError {
    match error {
        A4fError::Auth { .. } => ArticleError::Auth,
        A4fError::Timeout(_) | A4fError::Io { .. } | A4fError::Cancelled => ArticleError::Timeout,
        A4fError::Decode(a4f_nntp::decoder::Status::CrcError) => ArticleError::Corrupt {
            crc_expected: 0,
            crc_got: 0,
        },
        // A busy server or proxy (400, 502, 503): ask again later.
        A4fError::Protocol { reply, .. }
            if crate::error::busy_reply_code(&format!("response {reply}")).is_some() =>
        {
            ArticleError::Timeout
        }
        other => ArticleError::Protocol {
            detail: format!("{server}: {other}"),
        },
    }
}
