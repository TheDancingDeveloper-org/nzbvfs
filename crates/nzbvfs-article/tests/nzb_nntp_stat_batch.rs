//! WI-4523: STATs queued on one `nzb-nntp` lane are pipelined, so a release
//! check costs one round trip per batch, not one per article.
//!
//! The mock answers each `STAT` `LATENCY` after it *arrived* (not after the
//! previous reply) and records how many were on the wire at once.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use atlas::config::UsenetServer;
use nzbvfs_article::{ArticleSource, MessageId, NzbNntpArticleSource, Presence, SourceConfig};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::TcpListener;
use tokio::sync::mpsc;

const LATENCY: Duration = Duration::from_millis(200);

async fn start() -> (u16, Arc<AtomicUsize>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let peak = Arc::new(AtomicUsize::new(0));
    let seen = peak.clone();
    tokio::spawn(async move {
        loop {
            let Ok((socket, _)) = listener.accept().await else {
                return;
            };
            let seen = seen.clone();
            tokio::spawn(async move {
                let (read, mut write) = socket.into_split();
                let mut lines = BufReader::new(read).lines();
                write.write_all(b"200 ready\r\n").await.unwrap();
                let wire = Arc::new(AtomicUsize::new(0));
                let (due_tx, mut due_rx) = mpsc::unbounded_channel::<(Instant, Vec<u8>, bool)>();
                let answered = wire.clone();
                tokio::spawn(async move {
                    while let Some((due, reply, is_stat)) = due_rx.recv().await {
                        tokio::time::sleep_until(due.into()).await;
                        if is_stat {
                            answered.fetch_sub(1, Ordering::SeqCst);
                        }
                        if write.write_all(&reply).await.is_err() {
                            return;
                        }
                    }
                });
                while let Ok(Some(line)) = lines.next_line().await {
                    let (cmd, rest) = line.split_once(' ').unwrap_or((line.as_str(), ""));
                    let (reply, delay) = match cmd {
                        "CAPABILITIES" => (b"500 what\r\n".to_vec(), Duration::ZERO),
                        "AUTHINFO" if rest.starts_with("USER") => {
                            (b"381 password\r\n".to_vec(), Duration::ZERO)
                        }
                        "AUTHINFO" => (b"281 ok\r\n".to_vec(), Duration::ZERO),
                        "STAT" => {
                            let now = wire.fetch_add(1, Ordering::SeqCst) + 1;
                            seen.fetch_max(now, Ordering::SeqCst);
                            let reply = if rest.contains("gone") {
                                b"430 no such article\r\n".to_vec()
                            } else {
                                b"223 0 <x> exists\r\n".to_vec()
                            };
                            let _ = due_tx.send((Instant::now() + LATENCY, reply, true));
                            continue;
                        }
                        "QUIT" => (b"205 bye\r\n".to_vec(), Duration::ZERO),
                        _ => (b"500 what\r\n".to_vec(), Duration::ZERO),
                    };
                    let _ = due_tx.send((Instant::now() + delay, reply, false));
                }
            });
        }
    });
    (port, peak)
}

fn id(name: &str) -> MessageId {
    MessageId::parse(&format!("{name}@test")).unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn queued_stats_share_a_connection_and_a_round_trip() {
    let (port, peak) = start().await;
    let mut server = UsenetServer::new("127.0.0.1", "", "", port);
    server.ssl = Some(false);
    server.compress = Some(false);
    server.connections = Some(1);
    let config = SourceConfig {
        connect_timeout: Duration::from_secs(5),
        body_deadline: Duration::from_secs(5),
        ..Default::default()
    };
    // Depth 1, as in production: pipelining ARTICLEs is off, STATs still batch.
    let source = Arc::new(NzbNntpArticleSource::with_pipeline(&[server], config, 1));

    let started = Instant::now();
    let tasks: Vec<_> = (0..40)
        .map(|n| {
            let source = source.clone();
            tokio::spawn(async move {
                let name = if n == 7 {
                    "gone".to_string()
                } else {
                    format!("a{n}")
                };
                (n, source.exists(&id(&name)).await)
            })
        })
        .collect();
    let mut answers = Vec::new();
    for task in tasks {
        answers.push(task.await.unwrap());
    }
    let elapsed = started.elapsed();

    for (n, presence) in &answers {
        if *n == 7 {
            assert!(matches!(presence, Presence::Missing { .. }), "{presence:?}");
        } else {
            assert_eq!(*presence, Presence::Present, "stat {n}");
        }
    }
    // Serial would be 40 x 200 ms = 8 s on the one connection.
    assert!(
        elapsed < LATENCY * 12,
        "40 STATs took {elapsed:?}; serial would be {:?}",
        LATENCY * 40
    );
    assert!(
        peak.load(Ordering::SeqCst) > 1,
        "STATs were not on the wire together"
    );
}

/// WI-4525: a 64-deep batch on one lane, a 430 in the middle, every id
/// answered for itself.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_64_deep_batch_keeps_per_id_results_across_a_430() {
    let (port, peak) = start().await;
    let mut server = UsenetServer::new("127.0.0.1", "", "", port);
    server.ssl = Some(false);
    server.compress = Some(false);
    server.connections = Some(1);
    let config = SourceConfig {
        connect_timeout: Duration::from_secs(5),
        body_deadline: Duration::from_secs(10),
        ..Default::default()
    };
    let source = Arc::new(NzbNntpArticleSource::with_depths(&[server], config, 1, 64));

    let tasks: Vec<_> = (0..64)
        .map(|n| {
            let source = source.clone();
            tokio::spawn(async move {
                let name = if n == 31 {
                    "gone".to_string()
                } else {
                    format!("b{n}")
                };
                (n, source.exists(&id(&name)).await)
            })
        })
        .collect();
    for task in tasks {
        let (n, presence) = task.await.unwrap();
        if n == 31 {
            assert!(matches!(presence, Presence::Missing { .. }), "{presence:?}");
        } else {
            assert_eq!(presence, Presence::Present, "stat {n}");
        }
    }
    assert!(
        peak.load(Ordering::SeqCst) > 32,
        "the batch was not deeper than the old 32 cap: peak {}",
        peak.load(Ordering::SeqCst)
    );
}
