//! A TCP NNTP server over an [`ArticleStore`], for in-process tests and the
//! `nzbvfs-fixture serve` binary.

use std::collections::BTreeSet;
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, TcpStream};
use tokio::task::JoinHandle;

use crate::article::{Article, ArticleStore, article_headers};

/// One mocked provider: credentials, and the message-ids this "server" lacks
/// even though the shared store has them.
#[derive(Clone, Debug)]
pub struct MockServerConfig {
    pub username: String,
    pub password: String,
    pub missing: BTreeSet<String>,
    /// Delay before answering each `BODY`/`ARTICLE`/`HEAD`/`STAT`, standing
    /// in for a provider's round trip. Zero (the default) answers at once.
    /// Concurrency tests use it so a serialised path shows up as wall time.
    pub latency: Duration,
}

impl Default for MockServerConfig {
    fn default() -> Self {
        MockServerConfig {
            username: "fixture".into(),
            password: "fixture".into(),
            missing: BTreeSet::new(),
            latency: Duration::ZERO,
        }
    }
}

impl MockServerConfig {
    pub fn new(username: &str, password: &str) -> Self {
        MockServerConfig {
            username: username.into(),
            password: password.into(),
            missing: BTreeSet::new(),
            latency: Duration::ZERO,
        }
    }

    /// Answer every article request `latency` late. Each connection waits on
    /// its own, so N connections still overlap their waits.
    pub fn with_latency(mut self, latency: Duration) -> Self {
        self.latency = latency;
        self
    }

    pub fn missing<I, S>(mut self, ids: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        self.missing = ids.into_iter().map(Into::into).collect();
        self
    }

    fn requires_auth(&self) -> bool {
        !self.username.is_empty() || !self.password.is_empty()
    }
}

/// A cheap, thread-safe tally of what the server was asked for.
///
/// Tests that claim a path costs no NNTP take a snapshot, run the path, and
/// compare. The counters live beside the accept loop, so they see every
/// connection the client opens, not just the ones a single handler sees.
#[derive(Clone, Debug, Default)]
pub struct RequestCounts {
    inner: Arc<Counters>,
}

#[derive(Debug, Default)]
struct Counters {
    connections: AtomicU64,
    commands: AtomicU64,
    article_requests: AtomicU64,
}

impl RequestCounts {
    /// Connections accepted since the server started.
    pub fn connections(&self) -> u64 {
        self.inner.connections.load(Ordering::Relaxed)
    }

    /// Complete command lines read since the server started.
    pub fn commands(&self) -> u64 {
        self.inner.commands.load(Ordering::Relaxed)
    }

    /// `BODY`, `ARTICLE`, `HEAD` and `STAT` calls: the requests that can move
    /// an article off the server.
    pub fn article_requests(&self) -> u64 {
        self.inner.article_requests.load(Ordering::Relaxed)
    }
}

/// A running mock server. Dropping it aborts the accept loop; [`stop`] waits
/// for the task to finish.
///
/// [`stop`]: MockNntpServer::stop
pub struct MockNntpServer {
    addr: SocketAddr,
    task: Option<JoinHandle<()>>,
    counts: RequestCounts,
}

impl MockNntpServer {
    /// Bind `127.0.0.1:0` (an ephemeral port) and serve `store`.
    pub async fn start(store: ArticleStore, config: MockServerConfig) -> std::io::Result<Self> {
        Self::bind("127.0.0.1:0", store, config).await
    }

    /// Bind a specific address, e.g. `127.0.0.1:11190`.
    pub async fn bind(
        addr: &str,
        store: ArticleStore,
        config: MockServerConfig,
    ) -> std::io::Result<Self> {
        let listener = TcpListener::bind(addr).await?;
        let addr = listener.local_addr()?;
        let config = Arc::new(config);
        let counts = RequestCounts::default();
        let accept_counts = counts.clone();
        let task = tokio::spawn(async move {
            loop {
                let Ok((socket, _peer)) = listener.accept().await else {
                    return;
                };
                accept_counts
                    .inner
                    .connections
                    .fetch_add(1, Ordering::Relaxed);
                let store = store.clone();
                let config = config.clone();
                let counts = accept_counts.clone();
                tokio::spawn(async move {
                    let _ = serve_connection(socket, store, config, counts).await;
                });
            }
        });
        Ok(MockNntpServer {
            addr,
            task: Some(task),
            counts,
        })
    }

    pub fn addr(&self) -> SocketAddr {
        self.addr
    }

    pub fn port(&self) -> u16 {
        self.addr.port()
    }

    /// A live tally of connections and commands this server has served.
    pub fn request_counts(&self) -> RequestCounts {
        self.counts.clone()
    }

    /// Abort the accept loop. Connections already accepted finish on their own.
    pub async fn stop(mut self) {
        if let Some(task) = self.task.take() {
            task.abort();
            let _ = task.await;
        }
    }
}

impl Drop for MockNntpServer {
    fn drop(&mut self) {
        if let Some(task) = self.task.take() {
            task.abort();
        }
    }
}

async fn serve_connection(
    socket: TcpStream,
    store: ArticleStore,
    config: Arc<MockServerConfig>,
    counts: RequestCounts,
) -> std::io::Result<()> {
    let (read, mut write) = socket.into_split();
    let mut lines = BufReader::new(read).lines();
    write.write_all(b"200 nzbvfs-fixture ready\r\n").await?;
    let mut authenticated = !config.requires_auth();
    let mut pending_user: Option<String> = None;

    while let Some(line) = lines.next_line().await? {
        let line = line.trim_end_matches('\r');
        if line.is_empty() {
            continue;
        }
        counts.inner.commands.fetch_add(1, Ordering::Relaxed);
        let (verb, rest) = match line.split_once(' ') {
            Some((verb, rest)) => (verb.to_ascii_uppercase(), rest.trim()),
            None => (line.to_ascii_uppercase(), ""),
        };

        let reply: Vec<u8> = match verb.as_str() {
            "AUTHINFO" => {
                let (sub, value) = rest.split_once(' ').unwrap_or((rest, ""));
                match sub.to_ascii_uppercase().as_str() {
                    "USER" => {
                        // Do not say whether the user exists; the password decides.
                        pending_user = Some(value.to_string());
                        b"381 password required\r\n".to_vec()
                    }
                    "PASS" => {
                        let user_ok = config.username.is_empty()
                            || pending_user.as_deref() == Some(config.username.as_str());
                        if user_ok && (config.password.is_empty() || value == config.password) {
                            authenticated = true;
                            b"281 authentication accepted\r\n".to_vec()
                        } else {
                            b"481 authentication rejected\r\n".to_vec()
                        }
                    }
                    _ => b"501 unknown AUTHINFO command\r\n".to_vec(),
                }
            }
            "QUIT" => {
                write.write_all(b"205 closing connection\r\n").await?;
                return Ok(());
            }
            "CAPABILITIES" => {
                b"101 capabilities follow\r\nVERSION 2\r\nAUTHINFO USER\r\nREADER\r\n.\r\n".to_vec()
            }
            "DATE" => b"111 20261118000000\r\n".to_vec(),
            _ if !authenticated => b"480 authentication required\r\n".to_vec(),
            "GROUP" => {
                let group = if rest.is_empty() {
                    "alt.binaries.fixture"
                } else {
                    rest.split_whitespace()
                        .next()
                        .unwrap_or("alt.binaries.fixture")
                };
                format!("211 0 0 0 {group}\r\n").into_bytes()
            }
            "STAT" | "BODY" | "ARTICLE" | "HEAD" => {
                counts
                    .inner
                    .article_requests
                    .fetch_add(1, Ordering::Relaxed);
                if !config.latency.is_zero() {
                    tokio::time::sleep(config.latency).await;
                }
                let message_id = rest.trim_start_matches('<').trim_end_matches('>');
                let wanted = format!("<{message_id}>");
                match article_for(&store, &config, &wanted) {
                    Some(article) => match verb.as_str() {
                        "STAT" => format!("223 0 {wanted} article exists\r\n").into_bytes(),
                        "BODY" => {
                            let mut out = format!("222 0 {wanted} body follows\r\n").into_bytes();
                            push_dot_body(&mut out, &article.body);
                            out
                        }
                        "HEAD" => {
                            let mut out = format!("221 0 {wanted} headers follow\r\n").into_bytes();
                            push_headers(&mut out, &article);
                            out.extend_from_slice(b".\r\n");
                            out
                        }
                        _ => {
                            let mut out =
                                format!("220 0 {wanted} article follows\r\n").into_bytes();
                            push_headers(&mut out, &article);
                            out.extend_from_slice(b"\r\n");
                            push_dot_body(&mut out, &article.body);
                            out
                        }
                    },
                    None => b"430 no such article\r\n".to_vec(),
                }
            }
            _ => b"500 command not recognised\r\n".to_vec(),
        };
        write.write_all(&reply).await?;
    }
    Ok(())
}

fn article_for(
    store: &ArticleStore,
    config: &MockServerConfig,
    message_id: &str,
) -> Option<Article> {
    if config.missing.contains(message_id) {
        return None;
    }
    store.get(message_id)
}

fn push_headers(out: &mut Vec<u8>, article: &Article) {
    for (name, value) in article_headers(article) {
        out.extend_from_slice(name.as_bytes());
        out.extend_from_slice(b": ");
        out.extend_from_slice(value.as_bytes());
        out.extend_from_slice(b"\r\n");
    }
}

/// NNTP dot-stuffing: a body line that starts with `.` gets one more, and the
/// listing ends with a lone `.` line.
fn push_dot_body(out: &mut Vec<u8>, body: &[u8]) {
    let body = body.strip_suffix(b"\n").unwrap_or(body);
    if !body.is_empty() {
        for line in body.split(|b| *b == b'\n') {
            let line = line.strip_suffix(b"\r").unwrap_or(line);
            if line.first() == Some(&b'.') {
                out.push(b'.');
            }
            out.extend_from_slice(line);
            out.extend_from_slice(b"\r\n");
        }
    }
    out.extend_from_slice(b".\r\n");
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn dot_stuffing_round_trips_through_lines() {
        let mut out = Vec::new();
        push_dot_body(&mut out, b"one\r\n.dot\r\n\r\nthree");
        assert_eq!(out, b"one\r\n..dot\r\n\r\nthree\r\n.\r\n");
    }
}
