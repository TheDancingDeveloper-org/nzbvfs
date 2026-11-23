//! The `nzb-nntp` source pipelines for real (WI-4496): concurrent fetches
//! share a connection with several `ARTICLE` commands in flight, a reply that
//! names a different article than the request is an error and never bytes,
//! and the per-connection depth is exported.
//!
//! The mock here answers like a provider with a round trip: each reply is due
//! `latency` after its request *arrived*, not after the previous reply, which
//! is what makes a pipelined client faster than a serial one. (The fixture's
//! mock sleeps per command in turn, so it cannot show that.)

use std::future::Future;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use atlas::config::UsenetServer;
use nzbvfs_article::telemetry;
use nzbvfs_article::{ArticleError, ArticleSource, MessageId, NzbNntpArticleSource, SourceConfig};
use nzbvfs_fixture::fixture::{FixtureKind, FixtureOptions, generate};
use nzbvfs_fixture::yenc::PostOptions;
use nzbvfs_fixture::{Article, ArticleStore};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::TcpListener;
use tokio::sync::{Notify, mpsc};

#[derive(Clone, Copy, PartialEq, Eq)]
enum Mode {
    Normal,
    /// Replies to two requests in flight come back in the wrong order.
    Swap,
    /// Every ARTICLE is answered with a different article's reply.
    WrongId,
    /// An ARTICLE reply is held back until the test opens the gate, so the
    /// test decides what is queued behind it (no timing).
    Gated,
}

/// The two halves of a gated mock: it says when an ARTICLE reached it, and
/// holds that article's reply until released.
#[derive(Default)]
struct Gate {
    arrived: Notify,
    release: Notify,
}

struct Mock {
    gate: Arc<Gate>,
    port: u16,
    /// Most requests that were on the wire (received, not yet answered) at once.
    max_in_flight: Arc<AtomicUsize>,
}

fn dot_stuffed(body: &[u8]) -> Vec<u8> {
    let mut out = Vec::new();
    let body = body.strip_suffix(b"\n").unwrap_or(body);
    for line in body.split(|b| *b == b'\n') {
        let line = line.strip_suffix(b"\r").unwrap_or(line);
        if line.first() == Some(&b'.') {
            out.push(b'.');
        }
        out.extend_from_slice(line);
        out.extend_from_slice(b"\r\n");
    }
    out.extend_from_slice(b".\r\n");
    out
}

fn article_reply(article: &Article) -> Vec<u8> {
    let mut out = format!(
        "220 0 {id} article follows\r\nMessage-ID: {id}\r\nSubject: {}\r\n\r\n",
        article.subject,
        id = article.message_id
    )
    .into_bytes();
    out.extend_from_slice(&dot_stuffed(&article.body));
    out
}

async fn start(store: ArticleStore, latency: Duration, mode: Mode) -> Mock {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let max_in_flight = Arc::new(AtomicUsize::new(0));
    let peak = max_in_flight.clone();
    let gate = Arc::new(Gate::default());
    let shared_gate = gate.clone();
    tokio::spawn(async move {
        loop {
            let Ok((socket, _)) = listener.accept().await else {
                return;
            };
            let store = store.clone();
            let peak = peak.clone();
            let gate = shared_gate.clone();
            tokio::spawn(async move {
                let (read, mut write) = socket.into_split();
                let mut lines = BufReader::new(read).lines();
                write.write_all(b"200 ready\r\n").await.unwrap();
                let in_flight = Arc::new(AtomicUsize::new(0));
                let (due_tx, mut due_rx) = mpsc::unbounded_channel::<(Instant, Vec<u8>)>();
                let answered = in_flight.clone();
                let writer_gate = gate.clone();
                // Writer: replies leave in request order, each no earlier than
                // its due time. Swap mode holds the first of a pair back.
                tokio::spawn(async move {
                    let mut held: Option<Vec<u8>> = None;
                    let mut gated = mode == Mode::Gated;
                    while let Some((due, reply)) = due_rx.recv().await {
                        tokio::time::sleep_until(due.into()).await;
                        // Only the first article is held; later replies flow.
                        if gated && reply.starts_with(b"220") {
                            gated = false;
                            writer_gate.release.notified().await;
                        }
                        if mode == Mode::Swap && reply.starts_with(b"220") {
                            match held.take() {
                                None => {
                                    held = Some(reply);
                                    continue;
                                }
                                Some(first) => {
                                    let _ = write.write_all(&reply).await;
                                    let _ = write.write_all(&first).await;
                                    answered.fetch_sub(2, Ordering::SeqCst);
                                    continue;
                                }
                            }
                        }
                        let _ = write.write_all(&reply).await;
                        if reply.starts_with(b"220") || reply.starts_with(b"430") {
                            answered.fetch_sub(1, Ordering::SeqCst);
                        }
                    }
                });
                while let Ok(Some(line)) = lines.next_line().await {
                    let line = line.trim_end_matches('\r').to_string();
                    let (verb, rest) = line.split_once(' ').unwrap_or((line.as_str(), ""));
                    let id = rest.trim().trim_start_matches('<').trim_end_matches('>');
                    let reply: Vec<u8> = match verb.to_ascii_uppercase().as_str() {
                        "CAPABILITIES" => b"101 caps\r\nVERSION 2\r\nREADER\r\n.\r\n".to_vec(),
                        "AUTHINFO" if rest.starts_with("USER") => b"381 password\r\n".to_vec(),
                        "AUTHINFO" => b"281 ok\r\n".to_vec(),
                        "ARTICLE" => {
                            let now = in_flight.fetch_add(1, Ordering::SeqCst) + 1;
                            peak.fetch_max(now, Ordering::SeqCst);
                            // The store keys carry their angle brackets.
                            let wanted = format!("<{id}>");
                            let served = if mode == Mode::WrongId {
                                store.ids().into_iter().find(|other| *other != wanted)
                            } else {
                                Some(wanted)
                            };
                            let reply = match served.and_then(|s| store.get(&s)) {
                                Some(article) => article_reply(&article),
                                None => b"430 no such article\r\n".to_vec(),
                            };
                            let _ = due_tx.send((Instant::now() + latency, reply));
                            gate.arrived.notify_one();
                            continue;
                        }
                        "STAT" => b"223 0 <x> exists\r\n".to_vec(),
                        "QUIT" => b"205 bye\r\n".to_vec(),
                        _ => b"500 what\r\n".to_vec(),
                    };
                    let _ = due_tx.send((Instant::now(), reply));
                }
            });
        }
    });
    Mock {
        gate,
        port,
        max_in_flight,
    }
}

struct Posted {
    store: ArticleStore,
    ids: Vec<MessageId>,
    data: Vec<u8>,
}

fn post(root: &std::path::Path, articles: usize) -> Posted {
    let media = root.join("Episode.S01E01.mkv");
    let data: Vec<u8> = (0..(articles * 4096) as u32)
        .map(|n| (n.wrapping_mul(2654435761) >> 7) as u8)
        .collect();
    std::fs::write(&media, &data).unwrap();
    let fixture = generate(
        &media,
        &root.join("fixture"),
        &FixtureOptions {
            kinds: vec![FixtureKind::Plain],
            post: PostOptions {
                article_size: 4096,
                ..Default::default()
            },
            ..Default::default()
        },
    )
    .unwrap();
    let posted = fixture.releases[0]
        .posted_file("Episode.S01E01.mkv")
        .unwrap();
    assert_eq!(posted.articles.len(), articles);
    let ids = posted
        .articles
        .iter()
        .map(|a| MessageId::parse(&a.message_id).unwrap())
        .collect();
    Posted {
        store: fixture.store.clone(),
        ids,
        data,
    }
}

fn server(port: u16, connections: u32) -> UsenetServer {
    let mut server = UsenetServer::new("127.0.0.1", "", "", port);
    server.ssl = Some(false);
    server.compress = Some(false);
    server.connections = Some(connections);
    server
}

fn config() -> SourceConfig {
    SourceConfig {
        connect_timeout: Duration::from_secs(5),
        body_deadline: Duration::from_secs(5),
        ..Default::default()
    }
}

const LATENCY: Duration = Duration::from_millis(400);

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn concurrent_fetches_share_one_connection_and_overlap_their_latency() {
    let tmp = tempfile::tempdir().unwrap();
    let posted = post(tmp.path(), 4);
    let mock = start(posted.store.clone(), LATENCY, Mode::Normal).await;
    let source = NzbNntpArticleSource::with_pipeline(&[server(mock.port, 1)], config(), 4);

    let started = Instant::now();
    let (a, b, c, d) = tokio::join!(
        source.fetch(&posted.ids[0], Default::default()),
        source.fetch(&posted.ids[1], Default::default()),
        source.fetch(&posted.ids[2], Default::default()),
        source.fetch(&posted.ids[3], Default::default()),
    );
    let elapsed = started.elapsed();

    // Every article is its own bytes, in order: nothing crossed.
    let mut joined = Vec::new();
    for decoded in [a, b, c, d] {
        joined.extend_from_slice(&decoded.unwrap().data);
    }
    assert_eq!(joined, posted.data);

    // One latency plus transfer, not four of them.
    assert!(
        elapsed < LATENCY * 2,
        "4 articles took {elapsed:?}; serial would be {:?}",
        LATENCY * 4
    );
    assert_eq!(mock.max_in_flight.load(Ordering::SeqCst), 4);

    // The depth is exported per connection, and the lane is idle again.
    let text = telemetry::render();
    let series = format!(
        "nzbvfs_nntp_pipeline_depth{{client=\"nzb-nntp\",provider=\"127.0.0.1:{}\",connection=",
        mock.port
    );
    assert!(text.contains(&series), "no depth series\n{text}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn depth_one_does_not_pipeline() {
    let tmp = tempfile::tempdir().unwrap();
    let posted = post(tmp.path(), 3);
    let mock = start(
        posted.store.clone(),
        Duration::from_millis(50),
        Mode::Normal,
    )
    .await;
    let source = NzbNntpArticleSource::with_pipeline(&[server(mock.port, 1)], config(), 1);

    let (a, b, c) = tokio::join!(
        source.fetch(&posted.ids[0], Default::default()),
        source.fetch(&posted.ids[1], Default::default()),
        source.fetch(&posted.ids[2], Default::default()),
    );
    let mut joined = Vec::new();
    for decoded in [a, b, c] {
        joined.extend_from_slice(&decoded.unwrap().data);
    }
    assert_eq!(joined, posted.data);
    assert_eq!(mock.max_in_flight.load(Ordering::SeqCst), 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn replies_out_of_order_are_an_error_never_wrong_bytes() {
    let tmp = tempfile::tempdir().unwrap();
    let posted = post(tmp.path(), 2);
    let mock = start(posted.store.clone(), Duration::from_millis(100), Mode::Swap).await;
    let source = NzbNntpArticleSource::with_pipeline(&[server(mock.port, 1)], config(), 4);

    let (a, b) = tokio::join!(
        source.fetch(&posted.ids[0], Default::default()),
        source.fetch(&posted.ids[1], Default::default()),
    );
    assert_eq!(
        mock.max_in_flight.load(Ordering::SeqCst),
        2,
        "both on the wire"
    );
    for result in [a, b] {
        match result {
            Err(ArticleError::Protocol { detail }) => {
                assert!(detail.contains("desynchronised"), "{detail}")
            }
            other => panic!("a swapped reply must be a Protocol error, got {other:?}"),
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_reply_for_another_article_is_an_error_even_unpipelined() {
    let tmp = tempfile::tempdir().unwrap();
    let posted = post(tmp.path(), 2);
    let mock = start(posted.store.clone(), Duration::ZERO, Mode::WrongId).await;
    let source = NzbNntpArticleSource::with_pipeline(&[server(mock.port, 1)], config(), 1);

    match source.fetch(&posted.ids[0], Default::default()).await {
        Err(ArticleError::Protocol { detail }) => {
            assert!(detail.contains("desynchronised"), "{detail}")
        }
        other => panic!("a reply for another article must be an error, got {other:?}"),
    }
}

/// A STAT queued behind an article in flight is taken by the lane once the
/// article is answered. It must run alone as a STAT, never be pipelined as an
/// ARTICLE (whose reply would come back as article bytes: "STAT answered with
/// an unexpected body", WI-4505).
///
/// Gated, not timed: the mock holds the article's reply until the STAT is
/// provably queued. `exists` submits its job synchronously on first poll, so
/// polling it once after the article reached the mock puts the STAT in the
/// lane's queue behind the article in flight. Only then is the reply released.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_stat_queued_behind_an_article_runs_as_a_stat() {
    let tmp = tempfile::tempdir().unwrap();
    let posted = post(tmp.path(), 1);
    let mock = start(posted.store.clone(), Duration::ZERO, Mode::Gated).await;
    let source = NzbNntpArticleSource::with_pipeline(&[server(mock.port, 1)], config(), 4);

    let fetch = source.fetch(&posted.ids[0], Default::default());
    let exists = async {
        // The article is on the wire and its reply is held.
        tokio::time::timeout(Duration::from_secs(10), mock.gate.arrived.notified())
            .await
            .expect("the article never reached the mock");
        let mut stat = Box::pin(source.exists(&posted.ids[0]));
        // One poll submits the STAT; it cannot finish while the reply is held.
        std::future::poll_fn(|cx| {
            assert!(stat.as_mut().poll(cx).is_pending(), "STAT answered early");
            std::task::Poll::Ready(())
        })
        .await;
        mock.gate.release.notify_one();
        stat.await
    };
    let (fetched, presence) = tokio::join!(fetch, exists);
    assert_eq!(fetched.unwrap().data.as_ref(), posted.data);
    assert_eq!(presence, nzbvfs_article::Presence::Present, "STAT agrees");
}
