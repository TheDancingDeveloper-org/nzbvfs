//! WI-4529: STAT lanes are ranked by class. Intake STATs are taken before
//! Background ones, and Background STATs hold at most half the STAT lanes, so
//! a busy audit cannot starve intake. With no intake the audit still has its
//! whole share.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use atlas::config::UsenetServer;
use nzbvfs_article::priority::with_class;
use nzbvfs_article::{
    ArticleSource, FetchClass, MessageId, NzbNntpArticleSource, Presence, SourceConfig,
};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::TcpListener;
use tokio::sync::mpsc;

const LATENCY: Duration = Duration::from_millis(15);

#[derive(Default)]
struct Counters {
    /// Connections with a Background STAT unanswered now, and the most at once.
    bg_conns: AtomicUsize,
    peak_bg_conns: AtomicUsize,
    /// Every STAT in arrival order: true for an intake one.
    arrivals: Mutex<Vec<bool>>,
}

async fn start() -> (u16, Arc<Counters>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let c = Arc::new(Counters::default());
    let shared = c.clone();
    tokio::spawn(async move {
        loop {
            let Ok((socket, _)) = listener.accept().await else {
                return;
            };
            let c = shared.clone();
            tokio::spawn(async move {
                let (read, mut write) = socket.into_split();
                let mut lines = BufReader::new(read).lines();
                write.write_all(b"200 ready\r\n").await.unwrap();
                let (tx, mut rx) = mpsc::unbounded_channel::<(Vec<u8>, bool)>();
                let bg_pending = Arc::new(AtomicUsize::new(0));
                let (c2, b2) = (c.clone(), bg_pending.clone());
                tokio::spawn(async move {
                    while let Some((reply, bg)) = rx.recv().await {
                        tokio::time::sleep(LATENCY).await;
                        if bg && b2.fetch_sub(1, Ordering::SeqCst) == 1 {
                            c2.bg_conns.fetch_sub(1, Ordering::SeqCst);
                        }
                        if write.write_all(&reply).await.is_err() {
                            return;
                        }
                    }
                });
                while let Ok(Some(line)) = lines.next_line().await {
                    let cmd = line.split(' ').next().unwrap_or("");
                    let mut bg = false;
                    let reply: &[u8] = match cmd {
                        "AUTHINFO" if line.starts_with("AUTHINFO USER") => b"381 password\r\n",
                        "AUTHINFO" => b"281 ok\r\n",
                        "STAT" => {
                            bg = line.contains("<bg");
                            c.arrivals.lock().unwrap().push(!bg);
                            if bg && bg_pending.fetch_add(1, Ordering::SeqCst) == 0 {
                                let n = c.bg_conns.fetch_add(1, Ordering::SeqCst) + 1;
                                c.peak_bg_conns.fetch_max(n, Ordering::SeqCst);
                            }
                            b"223 0 <x> exists\r\n"
                        }
                        "QUIT" => b"205 bye\r\n",
                        _ => b"500 what\r\n",
                    };
                    let _ = tx.send((reply.to_vec(), bg));
                }
            });
        }
    });
    (port, c)
}

fn source(port: u16, connections: u32) -> Arc<NzbNntpArticleSource> {
    let mut server = UsenetServer::new("127.0.0.1", "", "", port);
    server.ssl = Some(false);
    server.compress = Some(false);
    server.connections = Some(connections);
    let config = SourceConfig {
        connect_timeout: Duration::from_secs(5),
        body_deadline: Duration::from_secs(30),
        ..Default::default()
    };
    Arc::new(NzbNntpArticleSource::with_pipeline(&[server], config, 4))
}

fn id(prefix: &str, n: usize) -> MessageId {
    MessageId::parse(&format!("{prefix}{n}@test")).unwrap()
}

fn spawn_stats(
    source: &Arc<NzbNntpArticleSource>,
    class: FetchClass,
    prefix: &'static str,
    count: usize,
) -> Vec<tokio::task::JoinHandle<Presence>> {
    (0..count)
        .map(|n| {
            let source = source.clone();
            tokio::spawn(async move {
                with_class(class, async { source.exists(&id(prefix, n)).await }).await
            })
        })
        .collect()
}

/// 16 lanes: 4 STAT lanes, 2 of them for Background. A Background flood is
/// queued; intake STATs arrive after and are served ahead of the flood, and
/// the flood never holds more than 2 lanes.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn intake_stats_go_first_and_background_is_capped() {
    let (port, c) = start().await;
    let source = source(port, 16);
    let bg = spawn_stats(&source, FetchClass::Background, "bg", 400);
    tokio::time::sleep(Duration::from_millis(150)).await;
    let before = c.arrivals.lock().unwrap().len();
    assert!(
        before < 300,
        "flood drained before intake arrived ({before})"
    );
    let intake = spawn_stats(&source, FetchClass::Intake, "in", 12);
    for task in intake {
        assert_eq!(task.await.unwrap(), Presence::Present);
    }
    let arrivals = c.arrivals.lock().unwrap().clone();
    let last_intake = arrivals.iter().rposition(|intake| *intake).unwrap();
    // Served within the batches already on the wire, not after the queue.
    assert!(
        last_intake < before + 40,
        "intake STATs queued behind the background flood (submitted at {before}, last served at {last_intake})"
    );
    for task in bg {
        assert_eq!(task.await.unwrap(), Presence::Present);
    }
    assert!(
        c.peak_bg_conns.load(Ordering::SeqCst) <= 2,
        "background STATs held {} lanes, the cap is half of 4",
        c.peak_bg_conns.load(Ordering::SeqCst)
    );
}

/// With no intake the Background STATs use their whole share.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn background_uses_its_full_share_without_intake() {
    let (port, c) = start().await;
    let source = source(port, 16);
    for task in spawn_stats(&source, FetchClass::Background, "bg", 400) {
        assert_eq!(task.await.unwrap(), Presence::Present);
    }
    assert_eq!(c.peak_bg_conns.load(Ordering::SeqCst), 2);
}
