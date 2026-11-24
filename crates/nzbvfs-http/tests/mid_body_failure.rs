//! WI-4532: a read failure part-way through a response must never leave the
//! client waiting. The fake file fails or stalls at a chosen offset; the
//! client reads rclone-style ranged requests and every wait is bounded by a
//! client-side timeout so a hang fails the test instead of the run.

use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering};
use std::time::{Duration, Instant};

use nzbvfs_http::{BoxFuture, Entry, FileReader, HttpConfig, Kind, Library, LibraryError, serve};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

const SIZE: usize = 200_000;
const CHUNK: usize = 16 * 1024;
/// A failure point inside the second chunk of a whole-file read.
const FAIL_AT: u64 = 20_000;

fn data() -> Vec<u8> {
    (0..SIZE).map(|n| (n.wrapping_mul(31) >> 3) as u8).collect()
}

#[derive(Clone, Copy, Debug)]
enum Fault {
    /// Reads at or past `FAIL_AT` fail for good.
    Fatal,
    /// Reads at or past `FAIL_AT` never return.
    Stall,
    /// Reads at or past `FAIL_AT` fail as "repair pending" this many times,
    /// then succeed (the repair completed).
    PendingThenOk(u32),
    /// Every read fails as "repair pending" (the repair outlasts the deadline).
    PendingForever,
}

struct Shared {
    fault: Fault,
    pending_seen: AtomicU32,
}

struct Fake(Arc<Shared>);

struct FakeReader(Arc<Shared>, Vec<u8>);

impl FileReader for FakeReader {
    fn size(&self) -> u64 {
        self.1.len() as u64
    }
    fn read_at<'a>(
        &'a self,
        offset: u64,
        buf: &'a mut [u8],
    ) -> BoxFuture<'a, Result<usize, LibraryError>> {
        Box::pin(async move {
            let past = |at: u64| offset + buf.len() as u64 > at;
            match self.0.fault {
                Fault::Fatal if past(FAIL_AT) => {
                    return Err(LibraryError::new(
                        false,
                        "repair failed: the PAR2 set does not cover this volume",
                    ));
                }
                Fault::Stall if past(FAIL_AT) => std::future::pending::<()>().await,
                Fault::PendingThenOk(times) if past(FAIL_AT) => {
                    if self.0.pending_seen.fetch_add(1, Ordering::SeqCst) < times {
                        return Err(LibraryError::new(
                            true,
                            "article <x> is being repaired; retry the read",
                        ));
                    }
                }
                Fault::PendingForever => {
                    return Err(LibraryError::new(
                        true,
                        "article <x> is being repaired; retry the read",
                    ));
                }
                _ => {}
            }
            let start = (offset as usize).min(self.1.len());
            let n = buf.len().min(self.1.len() - start);
            buf[..n].copy_from_slice(&self.1[start..start + n]);
            Ok(n)
        })
    }
}

impl Library for Fake {
    fn stat<'a>(&'a self, path: &'a str) -> BoxFuture<'a, Result<Option<Entry>, LibraryError>> {
        Box::pin(async move {
            Ok((path == "/f.mkv").then(|| Entry {
                name: "f.mkv".into(),
                path: path.into(),
                kind: Kind::File,
                size: SIZE as u64,
                mtime: 1_700_000_000,
            }))
        })
    }
    fn list<'a>(&'a self, _: &'a str) -> BoxFuture<'a, Result<Option<Vec<Entry>>, LibraryError>> {
        Box::pin(async { Ok(None) })
    }
    fn open<'a>(
        &'a self,
        _: &'a str,
    ) -> BoxFuture<'a, Result<Option<Box<dyn FileReader>>, LibraryError>> {
        Box::pin(async move {
            Ok(Some(
                Box::new(FakeReader(self.0.clone(), data())) as Box<dyn FileReader>
            ))
        })
    }
}

async fn start(fault: Fault, read_timeout: Duration) -> SocketAddr {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let config = HttpConfig {
        chunk_bytes: CHUNK,
        read_timeout,
        write_timeout: Duration::from_secs(5),
        ..HttpConfig::default()
    };
    let shared = Arc::new(Shared {
        fault,
        pending_seen: AtomicU32::new(0),
    });
    tokio::spawn(serve(listener, Arc::new(Fake(shared)), config));
    addr
}

struct Outcome {
    status: u16,
    retry_after: Option<String>,
    declared: usize,
    body: Vec<u8>,
    /// The body ended before `declared` bytes (the server closed on us).
    short: bool,
    elapsed: Duration,
}

/// One ranged GET on a fresh connection. A wait longer than `limit` panics:
/// that is the hang.
async fn get(addr: SocketAddr, range: Option<&str>, limit: Duration) -> Outcome {
    let began = Instant::now();
    let mut stream = TcpStream::connect(addr).await.unwrap();
    let mut req = String::from("GET /f.mkv HTTP/1.1\r\nHost: t\r\n");
    if let Some(range) = range {
        req.push_str(&format!("Range: bytes={range}\r\n"));
    }
    req.push_str("\r\n");
    stream.write_all(req.as_bytes()).await.unwrap();
    let mut head = Vec::new();
    while !head.ends_with(b"\r\n\r\n") {
        let mut b = [0u8; 1];
        tokio::time::timeout(limit, stream.read_exact(&mut b))
            .await
            .expect("HANG: no response head")
            .expect("connection closed before a response head");
        head.push(b[0]);
    }
    let head = String::from_utf8(head).unwrap();
    let status = head.split_whitespace().nth(1).unwrap().parse().unwrap();
    let header = |name: &str| {
        head.split("\r\n").find_map(|l| {
            let (n, v) = l.split_once(": ")?;
            n.eq_ignore_ascii_case(name).then(|| v.to_string())
        })
    };
    let declared: usize = header("content-length").unwrap().parse().unwrap();
    let retry_after = header("retry-after");
    let mut body = Vec::new();
    let mut short = false;
    while body.len() < declared {
        let mut buf = vec![0u8; 8192];
        match tokio::time::timeout(limit, stream.read(&mut buf))
            .await
            .expect("HANG: body stalled with the connection still open")
        {
            Ok(0) | Err(_) => {
                short = true;
                break;
            }
            Ok(n) => body.extend_from_slice(&buf[..n]),
        }
    }
    Outcome {
        status,
        retry_after,
        declared,
        body,
        short,
        elapsed: began.elapsed(),
    }
}

const LIMIT: Duration = Duration::from_secs(10);

#[tokio::test]
async fn an_unrecoverable_mid_body_error_closes_the_connection() {
    let addr = start(Fault::Fatal, Duration::from_secs(2)).await;
    let r = get(addr, None, LIMIT).await;
    assert_eq!(r.status, 200);
    assert!(r.short, "the client must see a short body, not a stall");
    assert!(r.body.len() < r.declared);
    assert_eq!(r.body, data()[..r.body.len()], "bytes sent are correct");
}

#[tokio::test]
async fn a_stalled_read_mid_range_ends_within_the_read_deadline() {
    let addr = start(Fault::Stall, Duration::from_millis(400)).await;
    let r = get(addr, Some("0-199999"), LIMIT).await;
    assert!(r.short, "the connection must be closed, not left open");
    assert!(r.elapsed < Duration::from_secs(5), "took {:?}", r.elapsed);
}

#[tokio::test]
async fn a_stalled_first_read_is_a_503_within_the_deadline() {
    let addr = start(Fault::Stall, Duration::from_millis(400)).await;
    // A range wholly past FAIL_AT: the very first chunk stalls.
    let r = get(addr, Some("100000-110000"), LIMIT).await;
    assert_eq!(r.status, 503);
    assert!(r.retry_after.is_some());
    assert!(r.elapsed < Duration::from_secs(5), "took {:?}", r.elapsed);
}

#[tokio::test]
async fn repair_pending_at_the_start_is_a_503_with_retry_after() {
    let addr = start(Fault::PendingForever, Duration::from_secs(2)).await;
    let r = get(addr, Some("0-9999"), LIMIT).await;
    assert_eq!(r.status, 503);
    assert_eq!(r.retry_after.as_deref(), Some("1"));
}

#[tokio::test]
async fn repair_pending_mid_body_that_completes_serves_the_full_body() {
    let addr = start(Fault::PendingThenOk(3), Duration::from_secs(10)).await;
    let r = get(addr, None, LIMIT).await;
    assert_eq!(r.status, 200);
    assert!(!r.short, "the repair finished inside the deadline");
    assert_eq!(r.body, data());
}

#[tokio::test]
async fn repair_pending_mid_body_that_outlasts_the_deadline_closes() {
    let addr = start(Fault::PendingThenOk(u32::MAX), Duration::from_millis(500)).await;
    let r = get(addr, None, LIMIT).await;
    assert!(r.short);
    assert!(r.elapsed < Duration::from_secs(5), "took {:?}", r.elapsed);
}

#[tokio::test]
async fn rclone_style_chunked_ranges_never_hang() {
    let addr = start(Fault::Fatal, Duration::from_secs(2)).await;
    let want = data();
    let step = 16 * 1024;
    let (mut at, mut good, mut failed) = (0usize, 0, 0);
    while at < SIZE {
        let end = (at + step).min(SIZE) - 1;
        let r = get(addr, Some(&format!("{at}-{end}")), LIMIT).await;
        if end as u64 >= FAIL_AT {
            // Either a clean 5xx or a short body, promptly, never a stall.
            assert!(r.status >= 500 || r.short, "range {at}-{end}");
            failed += 1;
        } else {
            assert_eq!(r.status, 206);
            assert_eq!(r.body, want[at..=end]);
            good += 1;
        }
        at = end + 1;
    }
    assert!(good >= 1 && failed >= 1);
}
