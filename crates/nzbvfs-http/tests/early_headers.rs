//! GH-166: a cold first segment must not delay the response head. The fake
//! file's reads block on a gate the test opens only after it has seen the
//! head, so the head can only arrive early if the server sends it without
//! waiting for the first read. No timing is a pass condition: the waits are
//! bounded only so a regression fails instead of hanging.

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use nzbvfs_http::{BoxFuture, Entry, FileReader, HttpConfig, Kind, Library, LibraryError, serve};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::watch;

const SIZE: usize = 100_000;
const LIMIT: Duration = Duration::from_secs(10);

fn data() -> Vec<u8> {
    (0..SIZE).map(|n| (n.wrapping_mul(7) >> 2) as u8).collect()
}

#[derive(Clone, Copy, PartialEq)]
enum Gate {
    Closed,
    Open,
    Fail,
}

struct Fake(watch::Receiver<Gate>);
struct FakeReader(watch::Receiver<Gate>);

impl FileReader for FakeReader {
    fn size(&self) -> u64 {
        SIZE as u64
    }
    fn read_at<'a>(
        &'a self,
        offset: u64,
        buf: &'a mut [u8],
    ) -> BoxFuture<'a, Result<usize, LibraryError>> {
        Box::pin(async move {
            let mut gate = self.0.clone();
            let state = *gate
                .wait_for(|g| *g != Gate::Closed)
                .await
                .expect("gate dropped");
            if state == Gate::Fail {
                return Err(LibraryError::new(false, "article missing on every server"));
            }
            let all = data();
            let start = (offset as usize).min(all.len());
            let n = buf.len().min(all.len() - start);
            buf[..n].copy_from_slice(&all[start..start + n]);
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
                Box::new(FakeReader(self.0.clone())) as Box<dyn FileReader>
            ))
        })
    }
}

async fn start() -> (SocketAddr, watch::Sender<Gate>) {
    let (tx, rx) = watch::channel(Gate::Closed);
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let config = HttpConfig {
        chunk_bytes: 16 * 1024,
        // The gate stays shut until the test opens it; the read deadline must
        // not end the response first.
        read_timeout: Duration::from_secs(60),
        head_grace: Duration::ZERO,
        ..HttpConfig::default()
    };
    tokio::spawn(serve(listener, Arc::new(Fake(rx)), config));
    (addr, tx)
}

async fn send_range(addr: SocketAddr, range: &str) -> TcpStream {
    let mut stream = TcpStream::connect(addr).await.unwrap();
    let req = format!("GET /f.mkv HTTP/1.1\r\nHost: t\r\nRange: bytes={range}\r\n\r\n");
    stream.write_all(req.as_bytes()).await.unwrap();
    stream
}

async fn read_head(stream: &mut TcpStream) -> String {
    let mut head = Vec::new();
    while !head.ends_with(b"\r\n\r\n") {
        let mut b = [0u8; 1];
        tokio::time::timeout(LIMIT, stream.read_exact(&mut b))
            .await
            .expect("HANG: no response head while the first segment is pending")
            .expect("connection closed before a response head");
        head.push(b[0]);
    }
    String::from_utf8(head).unwrap()
}

#[tokio::test]
async fn headers_arrive_before_the_first_segment_and_the_body_follows() {
    let (addr, gate) = start().await;
    let mut stream = send_range(addr, "1000-60999").await;
    // The gate is still closed: no byte of the file can have been read.
    let head = read_head(&mut stream).await;
    assert!(head.starts_with("HTTP/1.1 206 "), "{head}");
    assert!(
        head.contains("Content-Range: bytes 1000-60999/100000"),
        "{head}"
    );
    assert!(head.contains("Content-Length: 60000"), "{head}");
    gate.send(Gate::Open).unwrap();
    let mut body = vec![0u8; 60_000];
    tokio::time::timeout(LIMIT, stream.read_exact(&mut body))
        .await
        .expect("HANG: body")
        .unwrap();
    assert_eq!(body, data()[1000..61_000]);
}

#[tokio::test]
async fn a_segment_failing_after_the_head_aborts_the_connection() {
    let (addr, gate) = start().await;
    let mut stream = send_range(addr, "0-59999").await;
    let head = read_head(&mut stream).await;
    assert!(head.starts_with("HTTP/1.1 206 "), "{head}");
    gate.send(Gate::Fail).unwrap();
    // The server must close rather than leave a 206 that looks complete: the
    // client reads fewer than the 60000 promised bytes, then EOF.
    let mut got = Vec::new();
    tokio::time::timeout(LIMIT, stream.read_to_end(&mut got))
        .await
        .expect("HANG: connection left open after the failure")
        .ok();
    assert!(got.len() < 60_000, "got {} bytes", got.len());
}
