//! WI-4524: queued STATs open lanes up to the server cap instead of piling
//! onto the ~`outstanding / depth` lanes an article queue would open.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use atlas::config::UsenetServer;
use nzbvfs_article::{ArticleSource, MessageId, NzbNntpArticleSource, Presence, SourceConfig};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::TcpListener;

const LATENCY: Duration = Duration::from_millis(300);

/// Returns the port and the peak number of connections with a STAT unanswered.
async fn start() -> (u16, Arc<AtomicUsize>, Arc<AtomicUsize>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let busy = Arc::new(AtomicUsize::new(0));
    let peak = Arc::new(AtomicUsize::new(0));
    let conns = Arc::new(AtomicUsize::new(0));
    let (b, p, c) = (busy.clone(), peak.clone(), conns.clone());
    tokio::spawn(async move {
        loop {
            let Ok((socket, _)) = listener.accept().await else {
                return;
            };
            c.fetch_add(1, Ordering::SeqCst);
            let (b, p) = (b.clone(), p.clone());
            tokio::spawn(async move {
                let (read, mut write) = socket.into_split();
                let mut lines = BufReader::new(read).lines();
                write.write_all(b"200 ready\r\n").await.unwrap();
                let mut waiting = false;
                while let Ok(Some(line)) = lines.next_line().await {
                    let cmd = line.split(' ').next().unwrap_or("");
                    let reply: &[u8] = match cmd {
                        "AUTHINFO" if line.starts_with("AUTHINFO USER") => b"381 password\r\n",
                        "AUTHINFO" => b"281 ok\r\n",
                        "STAT" => {
                            if !waiting {
                                waiting = true;
                                p.fetch_max(b.fetch_add(1, Ordering::SeqCst) + 1, Ordering::SeqCst);
                            }
                            tokio::time::sleep(LATENCY).await;
                            if waiting {
                                waiting = false;
                                b.fetch_sub(1, Ordering::SeqCst);
                            }
                            b"223 0 <x> exists\r\n"
                        }
                        "QUIT" => b"205 bye\r\n",
                        _ => b"500 what\r\n",
                    };
                    if write.write_all(reply).await.is_err() {
                        return;
                    }
                }
            });
        }
    });
    (port, peak, conns)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn many_queued_stats_open_lanes_up_to_the_cap() {
    let (port, peak, conns) = start().await;
    let mut server = UsenetServer::new("127.0.0.1", "", "", port);
    server.ssl = Some(false);
    server.compress = Some(false);
    server.connections = Some(25); // direct cap 80% = 20 is applied by callers; here 25 is the cap
    let config = SourceConfig {
        connect_timeout: Duration::from_secs(5),
        body_deadline: Duration::from_secs(5),
        ..Default::default()
    };
    let source = Arc::new(NzbNntpArticleSource::with_pipeline(&[server], config, 4));

    let tasks: Vec<_> = (0..60)
        .map(|n| {
            let source = source.clone();
            tokio::spawn(async move {
                source
                    .exists(&MessageId::parse(&format!("a{n}@test")).unwrap())
                    .await
            })
        })
        .collect();
    for task in tasks {
        assert_eq!(task.await.unwrap(), Presence::Present);
    }
    let lanes = peak.load(Ordering::SeqCst);
    assert!(lanes >= 20, "only {lanes} connections stat together");
    assert!(
        conns.load(Ordering::SeqCst) <= 25,
        "more connections than the server cap"
    );
}
