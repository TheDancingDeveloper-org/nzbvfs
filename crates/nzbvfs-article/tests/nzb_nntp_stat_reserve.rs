//! WI-4524 review: STAT batches hold at most a quarter of a server's lanes,
//! never share a lane with in-flight ARTICLEs, and leave lanes for ARTICLE
//! work however many STATs are queued; each server's cap holds on its own.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use atlas::config::UsenetServer;
use nzbvfs_article::telemetry;
use nzbvfs_article::{ArticleSource, MessageId, NzbNntpArticleSource, Presence, SourceConfig};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::TcpListener;
use tokio::sync::mpsc;

const LATENCY: Duration = Duration::from_millis(15);

#[derive(Default)]
struct Counters {
    /// STAT/ARTICLE commands that arrived while the other kind was unanswered
    /// on the same connection.
    mixed: AtomicUsize,
    /// STATs received and not yet answered, across connections.
    stats_pending: AtomicUsize,
    /// Connections with a STAT unanswered now, and the most at once.
    stat_conns: AtomicUsize,
    peak_stat_conns: AtomicUsize,
    /// Open connections now, and the most at once.
    open: AtomicUsize,
    peak_open: AtomicUsize,
    /// STATs still unanswered each time an ARTICLE arrived (the smallest).
    min_stats_at_article: AtomicUsize,
}

async fn start(stat_present: bool) -> (u16, Arc<Counters>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let c = Arc::new(Counters {
        min_stats_at_article: AtomicUsize::new(usize::MAX),
        ..Default::default()
    });
    let shared = c.clone();
    tokio::spawn(async move {
        loop {
            let Ok((socket, _)) = listener.accept().await else {
                return;
            };
            let c = shared.clone();
            tokio::spawn(async move {
                let now = c.open.fetch_add(1, Ordering::SeqCst) + 1;
                c.peak_open.fetch_max(now, Ordering::SeqCst);
                let (read, mut write) = socket.into_split();
                let mut lines = BufReader::new(read).lines();
                write.write_all(b"200 ready\r\n").await.unwrap();
                let (tx, mut rx) = mpsc::unbounded_channel::<Vec<u8>>();
                let articles = Arc::new(AtomicUsize::new(0));
                let stats = Arc::new(AtomicUsize::new(0));
                let (c2, a2, s2) = (c.clone(), articles.clone(), stats.clone());
                tokio::spawn(async move {
                    while let Some(reply) = rx.recv().await {
                        tokio::time::sleep(LATENCY).await;
                        if reply.starts_with(b"22") || reply.starts_with(b"430 stat") {
                            // a STAT reply
                            c2.stats_pending.fetch_sub(1, Ordering::SeqCst);
                            if s2.fetch_sub(1, Ordering::SeqCst) == 1 {
                                c2.stat_conns.fetch_sub(1, Ordering::SeqCst);
                            }
                        } else if reply.starts_with(b"430 art") {
                            a2.fetch_sub(1, Ordering::SeqCst);
                        }
                        if write.write_all(&reply).await.is_err() {
                            return;
                        }
                    }
                });
                while let Ok(Some(line)) = lines.next_line().await {
                    let cmd = line.split(' ').next().unwrap_or("");
                    let reply: &[u8] = match cmd {
                        "AUTHINFO" if line.starts_with("AUTHINFO USER") => b"381 password\r\n",
                        "AUTHINFO" => b"281 ok\r\n",
                        "STAT" => {
                            if articles.load(Ordering::SeqCst) > 0 {
                                c.mixed.fetch_add(1, Ordering::SeqCst);
                            }
                            c.stats_pending.fetch_add(1, Ordering::SeqCst);
                            if stats.fetch_add(1, Ordering::SeqCst) == 0 {
                                let n = c.stat_conns.fetch_add(1, Ordering::SeqCst) + 1;
                                c.peak_stat_conns.fetch_max(n, Ordering::SeqCst);
                            }
                            if stat_present {
                                b"223 0 <x> exists\r\n"
                            } else {
                                b"430 stat none\r\n"
                            }
                        }
                        "ARTICLE" | "BODY" => {
                            if stats.load(Ordering::SeqCst) > 0 {
                                c.mixed.fetch_add(1, Ordering::SeqCst);
                            }
                            c.min_stats_at_article.fetch_min(
                                c.stats_pending.load(Ordering::SeqCst),
                                Ordering::SeqCst,
                            );
                            articles.fetch_add(1, Ordering::SeqCst);
                            b"430 art none\r\n"
                        }
                        "QUIT" => b"205 bye\r\n",
                        _ => b"500 what\r\n",
                    };
                    let _ = tx.send(reply.to_vec());
                }
                c.open.fetch_sub(1, Ordering::SeqCst);
            });
        }
    });
    (port, c)
}

fn server(port: u16, connections: u32, priority: u32) -> UsenetServer {
    let mut server = UsenetServer::new("127.0.0.1", "", "", port);
    server.ssl = Some(false);
    server.compress = Some(false);
    server.connections = Some(connections);
    server.priority = i64::from(priority);
    server
}

fn config() -> SourceConfig {
    SourceConfig {
        connect_timeout: Duration::from_secs(5),
        body_deadline: Duration::from_secs(10),
        ..Default::default()
    }
}

fn id(prefix: &str, n: usize) -> MessageId {
    MessageId::parse(&format!("{prefix}{n}@test")).unwrap()
}

/// A flood of queued STATs with ARTICLEs behind it: the ARTICLEs are served
/// while STATs are still queued, no lane carries both kinds, and STATs hold
/// no more than a quarter of the lanes.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn stat_flood_leaves_lanes_for_articles() {
    let (port, c) = start(true).await;
    let source = Arc::new(NzbNntpArticleSource::with_pipeline(
        &[server(port, 8, 0)],
        config(),
        4,
    ));
    let stats: Vec<_> = (0..300)
        .map(|n| {
            let source = source.clone();
            tokio::spawn(async move { source.exists(&id("s", n)).await })
        })
        .collect();
    tokio::time::sleep(Duration::from_millis(100)).await;
    let articles: Vec<_> = (0..12)
        .map(|n| {
            let source = source.clone();
            tokio::spawn(async move { source.fetch(&id("a", n), Default::default()).await })
        })
        .collect();
    for task in articles {
        // The article is missing on the mock; what matters is that it is asked.
        let _ = task.await.unwrap();
    }
    let at_article = c.min_stats_at_article.load(Ordering::SeqCst);
    assert!(
        at_article > 0 && at_article != usize::MAX,
        "ARTICLEs waited behind the STAT flood (STATs pending when one arrived: {at_article})"
    );
    for task in stats {
        assert_eq!(task.await.unwrap(), Presence::Present);
    }
    assert_eq!(
        c.mixed.load(Ordering::SeqCst),
        0,
        "STAT shared a lane with ARTICLE"
    );
    assert!(
        c.peak_stat_conns.load(Ordering::SeqCst) <= 2,
        "STATs held {} lanes, the cap is a quarter of 8",
        c.peak_stat_conns.load(Ordering::SeqCst)
    );
}

/// The STAT-lane cap holds, is at least one lane, and each lane batches.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn stat_lanes_are_capped_and_batched() {
    let (port, c) = start(true).await;
    let source = Arc::new(NzbNntpArticleSource::with_pipeline(
        &[server(port, 3, 0)], // a quarter of 3 rounds to 0: at least 1
        config(),
        4,
    ));
    let tasks: Vec<_> = (0..90)
        .map(|n| {
            let source = source.clone();
            tokio::spawn(async move { source.exists(&id("t", n)).await })
        })
        .collect();
    for task in tasks {
        assert_eq!(task.await.unwrap(), Presence::Present);
    }
    assert_eq!(c.peak_stat_conns.load(Ordering::SeqCst), 1);
    // The per-lane batch size is exported, and the lanes batched (90 STATs
    // over one lane is more than one STAT per batch).
    let prefix = format!(
        "nzbvfs_nntp_stat_batch{{client=\"nzb-nntp\",provider=\"127.0.0.1:{port}\",connection="
    );
    let largest = telemetry::render()
        .lines()
        .filter(|l| l.starts_with(&prefix))
        .filter_map(|l| l.rsplit(' ').next()?.parse::<usize>().ok())
        .max()
        .expect("no nzbvfs_nntp_stat_batch sample");
    assert!(
        largest > 1,
        "STATs were not batched (largest batch {largest})"
    );
}

/// Each server keeps to its own `connections` cap.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn each_server_keeps_its_own_cap() {
    let (port_a, a) = start(false).await;
    let (port_b, b) = start(true).await;
    let source = Arc::new(NzbNntpArticleSource::with_pipeline(
        &[server(port_a, 4, 0), server(port_b, 9, 1)],
        config(),
        4,
    ));
    let mut tasks = Vec::new();
    for n in 0..120 {
        let exists_source = source.clone();
        tasks.push(tokio::spawn(async move {
            let _ = exists_source.exists(&id("m", n)).await;
        }));
        let source = source.clone();
        tasks.push(tokio::spawn(async move {
            let _ = source.fetch(&id("f", n), Default::default()).await;
        }));
    }
    for task in tasks {
        task.await.unwrap();
    }
    assert!(
        a.peak_open.load(Ordering::SeqCst) <= 4,
        "server A over its cap"
    );
    assert!(
        b.peak_open.load(Ordering::SeqCst) <= 9,
        "server B over its cap"
    );
    assert!(
        b.peak_open.load(Ordering::SeqCst) > 0,
        "server B never used"
    );
    assert_eq!(
        a.mixed.load(Ordering::SeqCst) + b.mixed.load(Ordering::SeqCst),
        0
    );
    assert!(a.peak_stat_conns.load(Ordering::SeqCst) <= 1);
    assert!(b.peak_stat_conns.load(Ordering::SeqCst) <= 2);
}
