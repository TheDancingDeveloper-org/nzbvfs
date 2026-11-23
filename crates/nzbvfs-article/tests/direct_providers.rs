//! Direct provider mode (WI-4522): nzb-nntp's source talks to several
//! providers itself. A 430 falls through to the next priority, caps hold under
//! load, equal-priority servers share the work, and a penalised server is
//! skipped until its penalty expires. Fake servers and fake credentials only.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use atlas::config::UsenetServer;
use nzbvfs_article::{
    ArticleError, ArticleSource, Clock, MessageId, NzbNntpArticleSource, SourceConfig, direct_cap,
};
use nzbvfs_fixture::fixture::{FixtureKind, FixtureOptions, generate};
use nzbvfs_fixture::yenc::PostOptions;
use nzbvfs_fixture::{Article, ArticleStore};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::TcpListener;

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

/// One fake provider: serves what `has` allows, one reply per command.
struct Provider {
    port: u16,
    /// ARTICLE commands received.
    articles: Arc<AtomicUsize>,
    /// Most connections open at once.
    peak_connections: Arc<AtomicUsize>,
    /// While set, the password is refused with 481.
    reject_auth: Arc<AtomicBool>,
}

async fn provider(store: ArticleStore, has: bool, latency: Duration, reject: bool) -> Provider {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let articles = Arc::new(AtomicUsize::new(0));
    let open = Arc::new(AtomicUsize::new(0));
    let peak = Arc::new(AtomicUsize::new(0));
    let reject_auth = Arc::new(AtomicBool::new(reject));
    let (a, o, p, r) = (
        articles.clone(),
        open.clone(),
        peak.clone(),
        reject_auth.clone(),
    );
    tokio::spawn(async move {
        loop {
            let Ok((socket, _)) = listener.accept().await else {
                return;
            };
            let (store, a, o, p, r) = (store.clone(), a.clone(), o.clone(), p.clone(), r.clone());
            tokio::spawn(async move {
                let now = o.fetch_add(1, Ordering::SeqCst) + 1;
                p.fetch_max(now, Ordering::SeqCst);
                let (read, mut write) = socket.into_split();
                let mut lines = BufReader::new(read).lines();
                let _ = write.write_all(b"200 ready\r\n").await;
                while let Ok(Some(line)) = lines.next_line().await {
                    let line = line.trim_end_matches('\r').to_string();
                    let (verb, rest) = line.split_once(' ').unwrap_or((line.as_str(), ""));
                    let id = rest.trim().trim_start_matches('<').trim_end_matches('>');
                    let reply: Vec<u8> = match verb.to_ascii_uppercase().as_str() {
                        "CAPABILITIES" => b"101 caps\r\nVERSION 2\r\nREADER\r\n.\r\n".to_vec(),
                        "AUTHINFO" if rest.starts_with("USER") => b"381 password\r\n".to_vec(),
                        "AUTHINFO" if r.load(Ordering::SeqCst) => b"481 rejected\r\n".to_vec(),
                        "AUTHINFO" => b"281 ok\r\n".to_vec(),
                        "ARTICLE" => {
                            a.fetch_add(1, Ordering::SeqCst);
                            tokio::time::sleep(latency).await;
                            match has.then(|| store.get(&format!("<{id}>"))).flatten() {
                                Some(article) => article_reply(&article),
                                None => b"430 no such article\r\n".to_vec(),
                            }
                        }
                        "STAT" => b"223 0 <x> exists\r\n".to_vec(),
                        "QUIT" => b"205 bye\r\n".to_vec(),
                        _ => b"500 what\r\n".to_vec(),
                    };
                    if write.write_all(&reply).await.is_err() {
                        break;
                    }
                }
                o.fetch_sub(1, Ordering::SeqCst);
            });
        }
    });
    Provider {
        port,
        articles,
        peak_connections: peak,
        reject_auth,
    }
}

fn server(port: u16, connections: u32, priority: i64) -> UsenetServer {
    let mut server = UsenetServer::new("127.0.0.1", "fake-user", "fake-pass", port);
    server.ssl = Some(false);
    server.compress = Some(false);
    server.connections = Some(connections);
    server.priority = priority;
    server
}

fn config() -> SourceConfig {
    SourceConfig {
        connect_timeout: Duration::from_secs(5),
        body_deadline: Duration::from_secs(10),
        ..Default::default()
    }
}

/// A clock the test advances.
#[derive(Debug)]
struct TestClock {
    base: Instant,
    offset_secs: AtomicU64,
}

impl Clock for TestClock {
    fn now(&self) -> Instant {
        self.base + Duration::from_secs(self.offset_secs.load(Ordering::SeqCst))
    }
}

fn count(provider: &Provider) -> usize {
    provider.articles.load(Ordering::SeqCst)
}

#[test]
fn the_cap_is_eighty_percent_and_never_zero() {
    assert_eq!(direct_cap(50), 40);
    assert_eq!(direct_cap(10), 8);
    assert_eq!(direct_cap(3), 2);
    assert_eq!(direct_cap(1), 1);
    assert_eq!(direct_cap(0), 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_430_on_the_first_server_falls_through_to_the_next() {
    let tmp = tempfile::tempdir().unwrap();
    let posted = post(tmp.path(), 3);
    let a = provider(posted.store.clone(), false, Duration::ZERO, false).await;
    let b = provider(posted.store.clone(), true, Duration::ZERO, false).await;
    let source =
        NzbNntpArticleSource::direct(&[server(a.port, 4, 0), server(b.port, 4, 1)], config(), 1);

    let mut joined = Vec::new();
    for id in &posted.ids {
        joined.extend_from_slice(&source.fetch(id, Default::default()).await.unwrap().data);
    }
    assert_eq!(joined, posted.data);
    assert_eq!(count(&a), 3, "the higher priority is asked first");
    assert_eq!(count(&b), 3, "and the next serves what it lacks");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn missing_means_missing_on_every_server() {
    let tmp = tempfile::tempdir().unwrap();
    let posted = post(tmp.path(), 1);
    let a = provider(posted.store.clone(), false, Duration::ZERO, false).await;
    let b = provider(posted.store.clone(), false, Duration::ZERO, false).await;
    let source =
        NzbNntpArticleSource::direct(&[server(a.port, 4, 0), server(b.port, 4, 1)], config(), 1);
    match source.fetch(&posted.ids[0], Default::default()).await {
        Err(ArticleError::Missing { tried }) => assert_eq!(tried.len(), 2),
        other => panic!("expected Missing, got {:?}", other.map(|d| d.data.len())),
    }
    assert_eq!((count(&a), count(&b)), (1, 1));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn connections_never_exceed_the_cap_under_load() {
    let tmp = tempfile::tempdir().unwrap();
    let posted = post(tmp.path(), 8);
    // An allowance of 5 caps at 4.
    let a = provider(posted.store.clone(), true, Duration::from_millis(40), false).await;
    let source = Arc::new(NzbNntpArticleSource::direct(
        &[server(a.port, 5, 0)],
        config(),
        1,
    ));

    load(&source, &posted.ids, 64).await;

    let peak = a.peak_connections.load(Ordering::SeqCst);
    assert!(peak <= 4, "peak {peak} connections exceeded the cap of 4");
    assert!(peak > 1, "the load should have used several connections");
    assert_eq!(count(&a), 64);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn equal_priority_servers_share_the_load_evenly() {
    let tmp = tempfile::tempdir().unwrap();
    let posted = post(tmp.path(), 8);
    let latency = Duration::from_millis(30);
    let a = provider(posted.store.clone(), true, latency, false).await;
    let b = provider(posted.store.clone(), true, latency, false).await;
    let c = provider(posted.store.clone(), true, latency, false).await;
    let spare = provider(posted.store.clone(), true, latency, false).await;
    let source = Arc::new(NzbNntpArticleSource::direct(
        &[
            server(a.port, 10, 0),
            server(b.port, 10, 0),
            server(c.port, 10, 0),
            server(spare.port, 10, 1),
        ],
        config(),
        1,
    ));

    load(&source, &posted.ids, 90).await;

    let counts = [count(&a), count(&b), count(&c)];
    assert_eq!(counts.iter().sum::<usize>(), 90);
    for n in counts {
        assert!((24..=36).contains(&n), "uneven spread: {counts:?}");
    }
    assert_eq!(
        count(&spare),
        0,
        "a lower priority is not used while the group answers"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_penalised_server_is_skipped_and_readmitted_after_expiry() {
    let tmp = tempfile::tempdir().unwrap();
    let posted = post(tmp.path(), 4);
    let a = provider(posted.store.clone(), true, Duration::ZERO, true).await;
    let b = provider(posted.store.clone(), true, Duration::ZERO, false).await;
    let clock = Arc::new(TestClock {
        base: Instant::now(),
        offset_secs: AtomicU64::new(0),
    });
    let config = SourceConfig {
        clock: clock.clone(),
        ..config()
    };
    let source =
        NzbNntpArticleSource::direct(&[server(a.port, 4, 0), server(b.port, 4, 1)], config, 1);

    // A refuses the credentials: the fetch is served by B and A is penalised.
    source
        .fetch(&posted.ids[0], Default::default())
        .await
        .unwrap();
    assert_eq!((count(&a), count(&b)), (0, 1));

    // A is fixed, but still penalised: it is not asked.
    a.reject_auth.store(false, Ordering::SeqCst);
    source
        .fetch(&posted.ids[1], Default::default())
        .await
        .unwrap();
    source
        .fetch(&posted.ids[2], Default::default())
        .await
        .unwrap();
    assert_eq!((count(&a), count(&b)), (0, 3), "penalised: skipped");

    // The penalty lapses and A, first by priority, serves again.
    clock.offset_secs.store(11 * 60, Ordering::SeqCst);
    source
        .fetch(&posted.ids[3], Default::default())
        .await
        .unwrap();
    assert_eq!((count(&a), count(&b)), (1, 3), "re-admitted after expiry");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_skipped_penalised_server_never_turns_absent_into_missing() {
    let tmp = tempfile::tempdir().unwrap();
    let posted = post(tmp.path(), 1);
    let a = provider(posted.store.clone(), true, Duration::ZERO, true).await;
    let b = provider(posted.store.clone(), false, Duration::ZERO, false).await;
    let source =
        NzbNntpArticleSource::direct(&[server(a.port, 4, 0), server(b.port, 4, 1)], config(), 1);
    // First fetch: A refuses auth (penalised), B says 430.
    let first = source.fetch(&posted.ids[0], Default::default()).await;
    assert!(
        matches!(first, Err(ArticleError::Auth)),
        "{:?}",
        first.err()
    );
    // Now A is skipped, B says 430: A was not asked, so not Missing.
    let second = source.fetch(&posted.ids[0], Default::default()).await;
    assert!(
        matches!(second, Err(ArticleError::Timeout)),
        "{:?}",
        second.err()
    );
}

/// `n` fetches at once, cycling through `ids`; every one must succeed.
async fn load(source: &Arc<NzbNntpArticleSource>, ids: &[MessageId], n: usize) {
    let mut set = tokio::task::JoinSet::new();
    for k in 0..n {
        let (source, id) = (source.clone(), ids[k % ids.len()].clone());
        set.spawn(async move { source.fetch(&id, Default::default()).await.is_ok() });
    }
    while let Some(done) = set.join_next().await {
        assert!(done.unwrap(), "a fetch failed under load");
    }
}
