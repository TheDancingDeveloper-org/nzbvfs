//! WI-4442 (#32, #42): N concurrent streams over the mock NNTP server with
//! injected per-article latency.
//!
//! The kernel hands FUSE requests to one session thread. The test models that
//! thread faithfully without `/dev/fuse`: N reader threads each issue
//! sequential reads into one channel, and a single "session" thread takes
//! them in arrival order and serves them the way the mount does. Two serving
//! strategies run over the same fixture:
//!
//! - `serial`: `block_on` each read on the session thread, which is what
//!   `FuseFs::read` did before WI-4442. A slow article parks every stream.
//! - `pool`: hand each read to [`ReadPool`] and return to the loop at once,
//!   which is what `FuseFs::read` does now.
//!
//! The assertions are on relative scaling (aggregate throughput at N readers
//! over one reader), never on absolute wall-clock time.

use std::fs;
use std::sync::Arc;
use std::sync::mpsc;
use std::time::{Duration, Instant};

use atlas::config::UsenetServer;
use nzbvfs_article::{AtlasArticleSource, SourceConfig};
use nzbvfs_engine::{DEFAULT_MAX_OPEN, Engine, Layout, Member};
use nzbvfs_fixture::fixture::{FixtureKind, FixtureOptions, generate};
use nzbvfs_fixture::nntp::{MockNntpServer, MockServerConfig};
use nzbvfs_fixture::yenc::PostOptions;
use nzbvfs_fuse::ReadPool;
use nzbvfs_nzb::Nzb;

/// One article, and one read: each read costs exactly one article fetch.
const ARTICLE: usize = 64 * 1024;
/// Sequential reads each reader makes per run.
const READS: usize = 4;
const LATENCY: Duration = Duration::from_millis(40);
const READERS: [usize; 4] = [1, 2, 4, 8];
/// Both strategies run every reader count, on disjoint articles.
const ARTICLES: usize = 2 * READS * (1 + 2 + 4 + 8);

type Source = AtlasArticleSource;

fn media_bytes(len: usize) -> Vec<u8> {
    (0..len)
        .map(|n| (n.wrapping_mul(2_654_435_761).rotate_left(7) >> 9) as u8)
        .collect()
}

fn server_config(port: u16) -> UsenetServer {
    let mut server = UsenetServer::new("127.0.0.1", "fixture", "fixture", port);
    server.ssl = Some(false);
    server.compress = Some(false);
    // More connections than readers: the provider is not the bottleneck.
    server.connections = Some(16);
    server.priority = 1;
    server
}

/// One read request as the session thread sees it.
struct Request {
    offset: u64,
    reply: mpsc::Sender<Result<Vec<u8>, String>>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Strategy {
    Serial,
    Pool,
}

/// A member over a fresh source and engine, so no run sees another's
/// connections or in-memory state.
fn member(port: u16, layout: &Layout) -> Arc<Member<Source>> {
    let source = Arc::new(AtlasArticleSource::with_config(
        &[server_config(port)],
        SourceConfig::default(),
    ));
    let engine = Engine::new(source, DEFAULT_MAX_OPEN);
    let release = engine.reopen("concurrent", layout.clone(), None).unwrap();
    release.member(0).unwrap().clone()
}

/// Serve `readers` streams of `READS` sequential reads, starting at article
/// `first`, through one session thread. Returns aggregate bytes per second.
fn run(
    strategy: Strategy,
    member: Arc<Member<Source>>,
    runtime: tokio::runtime::Handle,
    data: Arc<Vec<u8>>,
    readers: usize,
    first: usize,
) -> f64 {
    let (to_session, requests) = mpsc::channel::<Request>();
    let session = {
        let member = member.clone();
        std::thread::spawn(move || {
            let pool = ReadPool::new(runtime.clone(), 64);
            for request in requests {
                match strategy {
                    Strategy::Serial => {
                        let mut buf = vec![0u8; ARTICLE];
                        let outcome = runtime
                            .block_on(member.read_at(request.offset, &mut buf))
                            .map(|read| {
                                buf.truncate(read);
                                buf
                            })
                            .map_err(|error| error.to_string());
                        let _ = request.reply.send(outcome);
                    }
                    Strategy::Pool => {
                        let reply = request.reply;
                        pool.dispatch(
                            member.clone(),
                            request.offset,
                            ARTICLE as u32,
                            Duration::from_secs(30),
                            move |outcome, _elapsed| {
                                let _ = reply.send(outcome.map_err(|error| error.to_string()));
                            },
                        );
                    }
                }
            }
        })
    };

    let started = Instant::now();
    let streams: Vec<_> = (0..readers)
        .map(|reader| {
            let to_session = to_session.clone();
            let data = data.clone();
            std::thread::spawn(move || {
                for read in 0..READS {
                    let article = first + reader * READS + read;
                    let offset = (article * ARTICLE) as u64;
                    let (reply, answer) = mpsc::channel();
                    to_session.send(Request { offset, reply }).unwrap();
                    let bytes = answer.recv().unwrap().expect("read succeeds");
                    let at = article * ARTICLE;
                    assert_eq!(bytes.len(), ARTICLE, "full read at {offset}");
                    assert!(bytes == data[at..at + ARTICLE], "bytes at {offset} match");
                }
            })
        })
        .collect();
    for stream in streams {
        stream.join().unwrap();
    }
    let elapsed = started.elapsed();
    drop(to_session);
    session.join().unwrap();
    (readers * READS * ARTICLE) as f64 / elapsed.as_secs_f64()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn n_streams_scale_through_the_read_pool_but_not_through_one_blocking_thread() {
    let data = Arc::new(media_bytes(ARTICLES * ARTICLE));
    let tmp = tempfile::tempdir().unwrap();
    let media = tmp.path().join("Concurrent.S01E01.mkv");
    fs::write(&media, data.as_slice()).unwrap();
    let fixture = generate(
        &media,
        &tmp.path().join("fixture"),
        &FixtureOptions {
            kinds: vec![FixtureKind::Plain],
            post: PostOptions {
                article_size: ARTICLE,
                ..Default::default()
            },
            ..Default::default()
        },
    )
    .unwrap();
    let nzb = Nzb::open(&fixture.release(FixtureKind::Plain).unwrap().nzb).unwrap();
    let server = MockNntpServer::start(
        fixture.store.clone(),
        MockServerConfig::default().with_latency(LATENCY),
    )
    .await
    .unwrap();
    let intake = Arc::new(AtlasArticleSource::with_config(
        &[server_config(server.port())],
        SourceConfig::default(),
    ));
    let layout = Engine::new(intake, DEFAULT_MAX_OPEN)
        .open("concurrent", &nzb)
        .await
        .unwrap()
        .layout()
        .clone();
    assert_eq!(layout.members[0].size, data.len() as u64);

    let runtime = tokio::runtime::Handle::current();
    let port = server.port();
    let measured = tokio::task::spawn_blocking(move || {
        let mut first = 0usize;
        let mut measured = Vec::new();
        for strategy in [Strategy::Serial, Strategy::Pool] {
            let mut rates = Vec::new();
            for readers in READERS {
                let member = member(port, &layout);
                let rate = run(
                    strategy,
                    member,
                    runtime.clone(),
                    data.clone(),
                    readers,
                    first,
                );
                first += readers * READS;
                rates.push((readers, rate));
            }
            measured.push((strategy, rates));
        }
        measured
    })
    .await
    .unwrap();

    let mut scaling = Vec::new();
    for (strategy, rates) in &measured {
        let one = rates[0].1;
        let line: Vec<String> = rates
            .iter()
            .map(|(readers, rate)| {
                format!(
                    "{readers}r {:.2} MB/s (x{:.2})",
                    rate / 1_000_000.0,
                    rate / one
                )
            })
            .collect();
        eprintln!("{strategy:?}: {}", line.join(", "));
        scaling.push((*strategy, rates.last().unwrap().1 / one));
    }
    let serial = scaling[0].1;
    let pool = scaling[1].1;
    // One blocking session thread cannot overlap two fetches: eight readers
    // get about what one gets. This is the #32 baseline, kept as a control so
    // the measurement is known to be able to see serialisation.
    assert!(
        serial < 2.0,
        "the blocking control scaled x{serial:.2} at 8 readers"
    );
    // Through the pool the eight streams overlap their article waits: close
    // to linear, with room for scheduling noise.
    assert!(
        pool >= 4.0,
        "aggregate throughput at 8 readers is only x{pool:.2} of one reader"
    );
}
