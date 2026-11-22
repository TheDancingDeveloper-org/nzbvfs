//! WebDAV / range conformance against a fake in-memory catalogue, plus (when
//! `rclone` is installed) rclone's own `lsjson` and `cat --offset --count`.

use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use nzbvfs_http::{BoxFuture, Entry, FileReader, HttpConfig, Kind, Library, LibraryError, serve};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

const MTIME: i64 = 1_700_000_000;
const TOKEN: &str = "s3cret";

fn content(len: usize, salt: usize) -> Vec<u8> {
    (0..len)
        .map(|n| {
            (n.wrapping_mul(2_654_435_761)
                .rotate_left(11)
                .wrapping_add(salt)
                >> 7) as u8
        })
        .collect()
}

struct Fake {
    files: BTreeMap<String, Vec<u8>>,
    dirs: Vec<String>,
}

impl Fake {
    fn new() -> Self {
        let mut files = BTreeMap::new();
        files.insert(
            "/complete/tv/Show S01/Ep 01 [1080p].mkv".into(),
            content(300_000, 1),
        );
        files.insert("/complete/tv/Show S01/ep02.mkv".into(), content(70_001, 2));
        files.insert("/library/movie é.mkv".into(), content(10, 3));
        files.insert("/library/empty.mkv".into(), Vec::new());
        files.insert("/library/broken.mkv".into(), content(50_000, 4));
        let dirs = [
            "/",
            "/complete",
            "/complete/tv",
            "/complete/tv/Show S01",
            "/library",
        ]
        .map(String::from)
        .to_vec();
        Fake { files, dirs }
    }

    fn entry(&self, path: &str) -> Option<Entry> {
        let name = path.rsplit('/').next().unwrap_or("").to_string();
        if let Some(data) = self.files.get(path) {
            return Some(Entry {
                name,
                path: path.into(),
                kind: Kind::File,
                size: data.len() as u64,
                mtime: MTIME,
            });
        }
        self.dirs.iter().any(|d| d == path).then(|| Entry {
            name,
            path: path.into(),
            kind: Kind::Dir,
            size: 0,
            mtime: MTIME,
        })
    }
}

struct FakeReader(Vec<u8>, bool);

impl FileReader for FakeReader {
    fn size(&self) -> u64 {
        self.0.len() as u64
    }
    fn read_at<'a>(
        &'a self,
        offset: u64,
        buf: &'a mut [u8],
    ) -> BoxFuture<'a, Result<usize, LibraryError>> {
        Box::pin(async move {
            if self.1 {
                return Err(LibraryError::new(false, "article missing"));
            }
            // Short reads on purpose: the server must loop to fill a chunk.
            let start = (offset as usize).min(self.0.len());
            let n = buf.len().min(self.0.len() - start).min(7_777);
            buf[..n].copy_from_slice(&self.0[start..start + n]);
            Ok(n)
        })
    }
}

impl Library for Fake {
    fn stat<'a>(&'a self, path: &'a str) -> BoxFuture<'a, Result<Option<Entry>, LibraryError>> {
        Box::pin(async move { Ok(self.entry(path)) })
    }
    fn list<'a>(
        &'a self,
        path: &'a str,
    ) -> BoxFuture<'a, Result<Option<Vec<Entry>>, LibraryError>> {
        Box::pin(async move {
            if !self.dirs.iter().any(|d| d == path) {
                return Ok(None);
            }
            let prefix = if path == "/" {
                "/".to_string()
            } else {
                format!("{path}/")
            };
            let mut kids: BTreeMap<String, Entry> = BTreeMap::new();
            for p in self.files.keys().chain(self.dirs.iter()) {
                if let Some(rest) = p.strip_prefix(&prefix)
                    && !rest.is_empty()
                    && !rest.contains('/')
                {
                    kids.insert(rest.to_string(), self.entry(p).unwrap());
                }
            }
            Ok(Some(kids.into_values().collect()))
        })
    }
    fn open<'a>(
        &'a self,
        path: &'a str,
    ) -> BoxFuture<'a, Result<Option<Box<dyn FileReader>>, LibraryError>> {
        Box::pin(async move {
            Ok(self.files.get(path).map(|d| {
                Box::new(FakeReader(d.clone(), path.ends_with("broken.mkv"))) as Box<dyn FileReader>
            }))
        })
    }
}

async fn start(token: Option<&str>) -> SocketAddr {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let config = HttpConfig {
        token: token.map(String::from),
        chunk_bytes: 16 * 1024,
        ..HttpConfig::default()
    };
    tokio::spawn(serve(listener, Arc::new(Fake::new()), config));
    addr
}

struct Reply {
    status: u16,
    headers: BTreeMap<String, String>,
    body: Vec<u8>,
}

impl Reply {
    fn h(&self, name: &str) -> &str {
        self.headers
            .get(name)
            .map(String::as_str)
            .unwrap_or_else(|| panic!("no {name} header in {:?}", self.headers))
    }
    fn text(&self) -> String {
        String::from_utf8_lossy(&self.body).into_owned()
    }
}

/// One request on an existing connection. HEAD replies carry no body.
async fn request(
    stream: &mut TcpStream,
    method: &str,
    path: &str,
    headers: &[(&str, &str)],
) -> Reply {
    let mut text = format!("{method} {path} HTTP/1.1\r\nHost: test\r\n");
    for (name, value) in headers {
        text.push_str(&format!("{name}: {value}\r\n"));
    }
    text.push_str("\r\n");
    stream.write_all(text.as_bytes()).await.unwrap();
    let mut head = Vec::new();
    while !head.ends_with(b"\r\n\r\n") {
        let mut b = [0u8; 1];
        stream.read_exact(&mut b).await.unwrap();
        head.push(b[0]);
    }
    let head = String::from_utf8(head).unwrap();
    let mut lines = head.split("\r\n");
    let status = lines
        .next()
        .unwrap()
        .split_whitespace()
        .nth(1)
        .unwrap()
        .parse()
        .unwrap();
    let headers: BTreeMap<String, String> = lines
        .filter_map(|l| l.split_once(": "))
        .map(|(n, v)| (n.to_ascii_lowercase(), v.to_string()))
        .collect();
    let len: usize = headers
        .get("content-length")
        .map_or(0, |v| v.parse().unwrap());
    let mut body = vec![0u8; if method == "HEAD" { 0 } else { len }];
    stream.read_exact(&mut body).await.unwrap();
    Reply {
        status,
        headers,
        body,
    }
}

async fn once(addr: SocketAddr, method: &str, path: &str, headers: &[(&str, &str)]) -> Reply {
    let mut stream = TcpStream::connect(addr).await.unwrap();
    request(&mut stream, method, path, headers).await
}

const BIG: &str = "/complete/tv/Show%20S01/Ep%2001%20%5B1080p%5D.mkv";

fn big() -> Vec<u8> {
    content(300_000, 1)
}

#[tokio::test]
async fn propfind_depth_0_and_1() {
    let addr = start(None).await;
    let r = once(addr, "PROPFIND", "/", &[("Depth", "0")]).await;
    assert_eq!(r.status, 207);
    let xml = r.text();
    assert!(
        xml.contains("<D:href>/</D:href>") && xml.contains("<D:collection/>"),
        "{xml}"
    );
    assert_eq!(xml.matches("<D:response>").count(), 1, "{xml}");

    let r = once(
        addr,
        "PROPFIND",
        "/complete/tv/Show%20S01/",
        &[("Depth", "1")],
    )
    .await;
    assert_eq!(r.status, 207);
    let xml = r.text();
    assert_eq!(
        xml.matches("<D:response>").count(),
        3,
        "self plus two files: {xml}"
    );
    assert!(
        xml.contains("<D:href>/complete/tv/Show%20S01/</D:href>"),
        "{xml}"
    );
    assert!(
        xml.contains("<D:href>/complete/tv/Show%20S01/Ep%2001%20%5B1080p%5D.mkv</D:href>"),
        "{xml}"
    );
    assert!(
        xml.contains("<D:getcontentlength>300000</D:getcontentlength>"),
        "{xml}"
    );
    assert!(
        xml.contains("<D:getcontentlength>70001</D:getcontentlength>"),
        "{xml}"
    );
    assert!(xml.contains("Tue, 14 Nov 2023 22:13:20 GMT"), "{xml}");
    assert!(xml.contains("video/x-matroska"), "{xml}");

    let r = once(addr, "PROPFIND", "/library", &[("Depth", "1")]).await;
    let xml = r.text();
    assert!(
        xml.contains("movie%20%C3%A9.mkv")
            && xml.contains("<D:displayname>movie é.mkv</D:displayname>"),
        "{xml}"
    );

    let r = once(addr, "PROPFIND", BIG, &[("Depth", "1")]).await;
    assert_eq!(
        r.text().matches("<D:response>").count(),
        1,
        "a file has no children"
    );
    assert_eq!(
        once(addr, "PROPFIND", "/nope", &[("Depth", "0")])
            .await
            .status,
        404
    );
    // No Depth means infinity, which is refused.
    let r = once(addr, "PROPFIND", "/", &[]).await;
    assert_eq!(r.status, 403);
    assert!(r.text().contains("propfind-finite-depth"));
}

#[tokio::test]
async fn options_advertises_dav_and_write_methods_are_refused() {
    let addr = start(None).await;
    let r = once(addr, "OPTIONS", "/", &[]).await;
    assert_eq!(r.status, 200);
    assert_eq!(r.h("dav"), "1");
    assert!(r.h("allow").contains("PROPFIND"));
    for method in [
        "PUT",
        "DELETE",
        "MKCOL",
        "MOVE",
        "COPY",
        "PROPPATCH",
        "LOCK",
        "POST",
    ] {
        let r = once(addr, method, BIG, &[]).await;
        assert_eq!(r.status, 405, "{method}");
        assert!(r.h("allow").contains("GET"));
    }
}

#[tokio::test]
async fn full_get_and_head_agree_on_size() {
    let addr = start(None).await;
    let data = big();
    let head = once(addr, "HEAD", BIG, &[]).await;
    assert_eq!(head.status, 200);
    assert_eq!(head.h("content-length"), "300000");
    assert_eq!(head.h("accept-ranges"), "bytes");
    assert!(head.body.is_empty());
    let get = once(addr, "GET", BIG, &[]).await;
    assert_eq!(get.status, 200);
    assert_eq!(
        get.body.len(),
        head.h("content-length").parse::<usize>().unwrap(),
        "HEAD size == bytes read"
    );
    assert_eq!(
        get.body, data,
        "byte-exact across 16 KiB chunks and 7777-byte short reads"
    );
    assert_eq!(get.h("etag"), head.h("etag"));
    assert_eq!(get.h("last-modified"), "Tue, 14 Nov 2023 22:13:20 GMT");
    assert_eq!(get.h("content-type"), "video/x-matroska");
    // PROPFIND advertises the same ETag and length.
    let xml = once(addr, "PROPFIND", BIG, &[("Depth", "0")]).await.text();
    assert!(
        xml.contains(&format!("<D:getetag>{}</D:getetag>", get.h("etag")).replace('"', "&quot;")),
        "{xml}"
    );
}

#[tokio::test]
async fn ranged_reads_are_byte_exact() {
    let addr = start(None).await;
    let data = big();
    let cases: &[(&str, usize, usize)] = &[
        ("bytes=0-0", 0, 1),
        ("bytes=0-99", 0, 100),
        ("bytes=16380-16390", 16_380, 11),
        ("bytes=12345-200000", 12_345, 200_000 - 12_345 + 1),
        ("bytes=299000-", 299_000, 1_000),
        ("bytes=299999-299999", 299_999, 1),
        ("bytes=299000-999999", 299_000, 1_000),
        ("bytes=-500", 299_500, 500),
        ("bytes=-999999", 0, 300_000),
    ];
    for (header, start, len) in cases {
        let r = once(addr, "GET", BIG, &[("Range", header)]).await;
        assert_eq!(r.status, 206, "{header}");
        assert_eq!(r.body, data[*start..start + len], "{header}");
        assert_eq!(r.h("content-length"), len.to_string(), "{header}");
        assert_eq!(
            r.h("content-range"),
            format!("bytes {start}-{}/300000", start + len - 1),
            "{header}"
        );
    }
    // HEAD with a range reports the partial length without a body.
    let r = once(addr, "HEAD", BIG, &[("Range", "bytes=10-19")]).await;
    assert_eq!((r.status, r.h("content-length")), (206, "10"));
}

#[tokio::test]
async fn out_of_range_is_416() {
    let addr = start(None).await;
    for header in ["bytes=300000-", "bytes=999999-1000000", "bytes=-0"] {
        let r = once(addr, "GET", BIG, &[("Range", header)]).await;
        assert_eq!(r.status, 416, "{header}");
        assert_eq!(r.h("content-range"), "bytes */300000");
    }
    let r = once(addr, "GET", "/library/empty.mkv", &[("Range", "bytes=0-0")]).await;
    assert_eq!(r.status, 416);
    let r = once(addr, "GET", "/library/empty.mkv", &[]).await;
    assert_eq!((r.status, r.body.len()), (200, 0));
    // An invalid or multi-range header is ignored: the whole file.
    for header in ["bytes=5-2", "bytes=0-1,5-6", "lines=0-1"] {
        let r = once(
            addr,
            "GET",
            "/library/movie%20%C3%A9.mkv",
            &[("Range", header)],
        )
        .await;
        assert_eq!((r.status, r.body.len()), (200, 10), "{header}");
    }
}

#[tokio::test]
async fn validators_and_conditionals() {
    let addr = start(None).await;
    let first = once(addr, "HEAD", BIG, &[]).await;
    let again = once(addr, "HEAD", BIG, &[]).await;
    assert_eq!(first.h("etag"), again.h("etag"), "the ETag is stable");
    let etag = first.h("etag").to_string();
    let r = once(addr, "GET", BIG, &[("If-None-Match", &etag)]).await;
    assert_eq!((r.status, r.body.len()), (304, 0));
    let r = once(addr, "GET", BIG, &[("If-None-Match", "\"other\"")]).await;
    assert_eq!(r.status, 200);
    // If-Range: a current validator keeps the range, a stale one gets the file.
    let r = once(
        addr,
        "GET",
        BIG,
        &[("Range", "bytes=0-9"), ("If-Range", &etag)],
    )
    .await;
    assert_eq!(r.status, 206);
    let r = once(
        addr,
        "GET",
        BIG,
        &[("Range", "bytes=0-9"), ("If-Range", "\"stale\"")],
    )
    .await;
    assert_eq!((r.status, r.body.len()), (200, 300_000));
    let date = first.h("last-modified").to_string();
    let r = once(
        addr,
        "GET",
        BIG,
        &[("Range", "bytes=0-9"), ("If-Range", &date)],
    )
    .await;
    assert_eq!(r.status, 206);
}

#[tokio::test]
async fn keep_alive_serves_many_requests_on_one_connection() {
    let addr = start(None).await;
    let data = big();
    let mut stream = TcpStream::connect(addr).await.unwrap();
    for i in 0..5usize {
        let start = i * 40_000;
        let range = format!("bytes={start}-{}", start + 999);
        let r = request(&mut stream, "GET", BIG, &[("Range", &range)]).await;
        assert_eq!(r.status, 206);
        assert_eq!(r.body, data[start..start + 1_000]);
        let r = request(&mut stream, "PROPFIND", "/library", &[("Depth", "1")]).await;
        assert_eq!(r.status, 207);
    }
    // A 404 and a 416 leave the connection usable too.
    assert_eq!(request(&mut stream, "GET", "/nope", &[]).await.status, 404);
    assert_eq!(
        request(&mut stream, "GET", BIG, &[("Range", "bytes=999999-")])
            .await
            .status,
        416
    );
    assert_eq!(request(&mut stream, "HEAD", BIG, &[]).await.status, 200);
    // `Connection: close` ends it.
    let r = request(
        &mut stream,
        "GET",
        "/library/movie%20%C3%A9.mkv",
        &[("Connection", "close")],
    )
    .await;
    assert_eq!(r.h("connection"), "close");
    let mut rest = Vec::new();
    stream.read_to_end(&mut rest).await.unwrap();
    assert!(rest.is_empty());
}

#[tokio::test]
async fn paths_404_traversal_and_directories() {
    let addr = start(None).await;
    assert_eq!(
        once(addr, "GET", "/complete/nope.mkv", &[]).await.status,
        404
    );
    assert_eq!(
        once(addr, "GET", "/complete/%2e%2e/library", &[])
            .await
            .status,
        400
    );
    assert_eq!(once(addr, "GET", "/a/../library", &[]).await.status, 400);
    assert_eq!(once(addr, "GET", "/library%00", &[]).await.status, 400);
    assert_eq!(
        once(addr, "GET", "/complete/tv", &[]).await.status,
        405,
        "GET on a collection"
    );
    // Query strings and absolute-form targets are tolerated.
    assert_eq!(
        once(
            addr,
            "GET",
            &format!("{BIG}?x=1"),
            &[("Range", "bytes=0-0")]
        )
        .await
        .status,
        206
    );
}

#[tokio::test]
async fn a_failed_read_is_a_clean_5xx_not_a_cut_off_200() {
    let addr = start(None).await;
    let r = once(addr, "GET", "/library/broken.mkv", &[]).await;
    assert_eq!(r.status, 502);
    assert!(r.text().contains("article missing"));
    // The connection survives, so a retry does not need a new socket.
    let mut stream = TcpStream::connect(addr).await.unwrap();
    assert_eq!(
        request(&mut stream, "GET", "/library/broken.mkv", &[])
            .await
            .status,
        502
    );
    assert_eq!(
        request(&mut stream, "HEAD", "/library/broken.mkv", &[])
            .await
            .status,
        200,
        "HEAD never reads"
    );
}

#[tokio::test]
async fn token_auth_bearer_and_basic() {
    let addr = start(Some(TOKEN)).await;
    let r = once(addr, "PROPFIND", "/", &[("Depth", "0")]).await;
    assert_eq!(r.status, 401);
    assert!(r.h("www-authenticate").starts_with("Basic"));
    let bearer = format!("Bearer {TOKEN}");
    assert_eq!(
        once(
            addr,
            "PROPFIND",
            "/",
            &[("Depth", "0"), ("Authorization", &bearer)]
        )
        .await
        .status,
        207
    );
    // Basic: any user, the token as the password ("rclone" : "s3cret").
    let basic = "Basic cmNsb25lOnMzY3JldA==";
    assert_eq!(
        once(
            addr,
            "GET",
            BIG,
            &[("Range", "bytes=0-0"), ("Authorization", basic)]
        )
        .await
        .status,
        206
    );
    for wrong in [
        "Bearer nope",
        "Basic cmNsb25lOm5vcGU=",
        "Digest x",
        "Bearer",
    ] {
        assert_eq!(
            once(addr, "GET", BIG, &[("Authorization", wrong)])
                .await
                .status,
            401,
            "{wrong}"
        );
    }
    assert_eq!(
        once(addr, "OPTIONS", "/", &[]).await.status,
        401,
        "OPTIONS needs the token too"
    );
}

#[tokio::test]
async fn many_concurrent_ranged_readers() {
    let addr = start(None).await;
    let data = Arc::new(big());
    let tasks: Vec<_> = (0..12usize)
        .map(|i| {
            let data = data.clone();
            tokio::spawn(async move {
                let mut stream = TcpStream::connect(addr).await.unwrap();
                for step in 0..6usize {
                    let start = (i * 20_000 + step * 3_001) % 290_000;
                    let range = format!("bytes={start}-{}", start + 4_999);
                    let r = request(&mut stream, "GET", BIG, &[("Range", &range)]).await;
                    assert_eq!(r.status, 206);
                    assert_eq!(r.body, data[start..start + 5_000]);
                }
            })
        })
        .collect();
    for task in tasks {
        tokio::time::timeout(Duration::from_secs(30), task)
            .await
            .unwrap()
            .unwrap();
    }
}

fn rclone_available() -> bool {
    std::process::Command::new("rclone")
        .arg("version")
        .output()
        .map(|o| o.status.success())
        .unwrap_or(false)
}

/// rclone's own client against the server. Skipped when rclone is absent.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn rclone_lsjson_and_cat_offset_count() {
    if !rclone_available() {
        eprintln!("rclone conformance skipped: rclone is not installed");
        return;
    }
    let addr = start(Some(TOKEN)).await;
    let url = format!("http://{addr}");
    let data = big();
    let run = move |args: Vec<String>| {
        let url = url.clone();
        move || {
            std::process::Command::new("rclone")
                .args([
                    "--config",
                    "/dev/null",
                    "--webdav-url",
                    &url,
                    "--webdav-bearer-token",
                    TOKEN,
                ])
                .args(&args)
                .output()
                .unwrap()
        }
    };
    let ls = tokio::task::spawn_blocking(run(vec![
        "lsjson".into(),
        ":webdav:complete/tv/Show S01".into(),
        "--webdav-vendor".into(),
        "other".into(),
    ]))
    .await
    .unwrap();
    assert!(
        ls.status.success(),
        "{}",
        String::from_utf8_lossy(&ls.stderr)
    );
    let json = String::from_utf8(ls.stdout).unwrap();
    assert!(
        json.contains("\"Size\":300000") && json.contains("Ep 01 [1080p].mkv"),
        "{json}"
    );
    let cat = tokio::task::spawn_blocking(run(vec![
        "cat".into(),
        ":webdav:complete/tv/Show S01/Ep 01 [1080p].mkv".into(),
        "--offset".into(),
        "123456".into(),
        "--count".into(),
        "50000".into(),
        "--webdav-vendor".into(),
        "other".into(),
    ]))
    .await
    .unwrap();
    assert!(
        cat.status.success(),
        "{}",
        String::from_utf8_lossy(&cat.stderr)
    );
    assert_eq!(cat.stdout, data[123_456..173_456]);
}

/// Serve on 0.0.0.0 (so a non-loopback peer can connect) and return the
/// addresses a client can reach it on: loopback, and this host's own
/// non-loopback address when it has one.
async fn start_any(token: Option<&str>) -> Vec<SocketAddr> {
    let listener = TcpListener::bind("0.0.0.0:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let config = HttpConfig {
        token: token.map(String::from),
        chunk_bytes: 16 * 1024,
        ..HttpConfig::default()
    };
    tokio::spawn(serve(listener, Arc::new(Fake::new()), config));
    let mut addrs = vec![SocketAddr::from(([127, 0, 0, 1], port))];
    // Route lookup only: a UDP connect sends nothing.
    if let Ok(probe) = std::net::UdpSocket::bind("0.0.0.0:0")
        && probe.connect("192.0.2.1:9").is_ok()
        && let Ok(local) = probe.local_addr()
        && !local.ip().is_loopback()
        && !local.ip().is_unspecified()
    {
        addrs.push(SocketAddr::new(local.ip(), port));
    }
    addrs
}

#[tokio::test]
async fn no_token_serves_on_loopback() {
    let addr = start(None).await;
    assert_eq!(
        once(addr, "PROPFIND", "/", &[("Depth", "0")]).await.status,
        207
    );
}

#[tokio::test]
async fn token_is_required_from_every_peer_address() {
    let bearer = format!("Bearer {TOKEN}");
    for addr in start_any(Some(TOKEN)).await {
        let peer_kind = if addr.ip().is_loopback() {
            "loopback"
        } else {
            "non-loopback"
        };
        let r = once(addr, "GET", BIG, &[("Range", "bytes=0-0")]).await;
        assert_eq!(r.status, 401, "{peer_kind} {addr} without the token");
        let r = once(
            addr,
            "GET",
            BIG,
            &[("Range", "bytes=0-0"), ("Authorization", &bearer)],
        )
        .await;
        assert_eq!(r.status, 206, "{peer_kind} {addr} with the token");
    }
}
