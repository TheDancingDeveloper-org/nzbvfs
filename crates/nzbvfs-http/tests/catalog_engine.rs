//! The real `CatalogLibrary` (catalogue plus engine) over the mock NNTP
//! fixture, served and read back over HTTP. Same setup as FUSE's T11, minus
//! the mount.

use std::net::SocketAddr;
use std::sync::Arc;

use atlas::config::UsenetServer;
use nzbvfs_article::{AtlasArticleSource, SourceConfig};
use nzbvfs_catalog::{Catalog, NewMember};
use nzbvfs_engine::Engine;
use nzbvfs_fixture::fixture::{FixtureKind, FixtureOptions, generate};
use nzbvfs_fixture::nntp::{MockNntpServer, MockServerConfig};
use nzbvfs_fixture::yenc::PostOptions;
use nzbvfs_http::{CatalogLibrary, HttpConfig, serve};
use nzbvfs_nzb::Nzb;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

const PATH: &str = "/complete/tv/Show/Episode.S01E01.mkv";
const MTIME: i64 = 1_700_000_000;

fn media_bytes(len: usize) -> Vec<u8> {
    (0..len)
        .map(|n| {
            (n.wrapping_mul(2_654_435_761)
                .rotate_left(13)
                .wrapping_add(n >> 3)
                >> 11) as u8
        })
        .collect()
}

async fn get(
    addr: SocketAddr,
    method: &str,
    path: &str,
    range: Option<&str>,
) -> (u16, Vec<u8>, String) {
    let mut stream = TcpStream::connect(addr).await.unwrap();
    let mut req = format!("{method} {path} HTTP/1.1\r\nHost: t\r\nConnection: close\r\n");
    if let Some(range) = range {
        req.push_str(&format!("Range: {range}\r\n"));
    }
    req.push_str("\r\n");
    stream.write_all(req.as_bytes()).await.unwrap();
    let mut raw = Vec::new();
    stream.read_to_end(&mut raw).await.unwrap();
    let at = raw.windows(4).position(|w| w == b"\r\n\r\n").unwrap();
    let head = String::from_utf8_lossy(&raw[..at]).into_owned();
    let status = head.split_whitespace().nth(1).unwrap().parse().unwrap();
    (status, raw[at + 4..].to_vec(), head)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn catalogue_files_are_served_byte_exact_through_the_engine() {
    let data = media_bytes(200 * 1024);
    let tmp = tempfile::tempdir().unwrap();
    let media = tmp.path().join("Episode.S01E01.mkv");
    std::fs::write(&media, &data).unwrap();
    let fixture = generate(
        &media,
        &tmp.path().join("fixture"),
        &FixtureOptions {
            kinds: vec![FixtureKind::Plain],
            post: PostOptions {
                article_size: 48 * 1024,
                ..Default::default()
            },
            ..Default::default()
        },
    )
    .unwrap();
    let release = fixture.release(FixtureKind::Plain).unwrap();
    let nzb = Nzb::open(&release.nzb).unwrap();
    let nntp = MockNntpServer::start(fixture.store.clone(), MockServerConfig::default())
        .await
        .unwrap();
    let mut server = UsenetServer::new("127.0.0.1", "fixture", "fixture", nntp.port());
    server.ssl = Some(false);
    server.compress = Some(false);
    server.connections = Some(2);
    server.priority = 1;
    let source = Arc::new(AtlasArticleSource::with_config(
        &[server],
        SourceConfig::default(),
    ));
    let engine = Arc::new(Engine::with_default_capacity(source));
    let opened = engine.open("http", &nzb).await.unwrap();

    let catalog = Catalog::open_in_memory().unwrap();
    let id = catalog
        .insert(&NewMember::new(
            PATH,
            b"fixture-nzb".to_vec(),
            0,
            data.len() as u64,
            MTIME,
        ))
        .unwrap();
    catalog.mark_ready(id, opened.layout(), MTIME).unwrap();

    let library = Arc::new(CatalogLibrary::new(
        catalog,
        engine,
        tokio::runtime::Handle::current(),
    ));
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(serve(
        listener,
        library,
        HttpConfig {
            chunk_bytes: 32 * 1024,
            ..HttpConfig::default()
        },
    ));

    // The listing is the catalogue's tree.
    let (status, body, _) = get(addr, "PROPFIND", "/complete/tv/Show", None).await;
    assert_eq!(status, 403, "PROPFIND without Depth is refused");
    let _ = body;
    let mut stream = TcpStream::connect(addr).await.unwrap();
    stream
        .write_all(b"PROPFIND /complete/tv/Show HTTP/1.1\r\nHost: t\r\nDepth: 1\r\nConnection: close\r\n\r\n")
        .await
        .unwrap();
    let mut raw = Vec::new();
    stream.read_to_end(&mut raw).await.unwrap();
    let xml = String::from_utf8_lossy(&raw);
    assert!(xml.contains("207"), "{xml}");
    assert!(xml.contains("Episode.S01E01.mkv"), "{xml}");
    assert!(
        xml.contains(&format!(
            "<D:getcontentlength>{}</D:getcontentlength>",
            data.len()
        )),
        "{xml}"
    );

    // HEAD size == bytes read, and the whole file is byte-exact.
    let (status, _, head) = get(addr, "HEAD", PATH, None).await;
    assert_eq!(status, 200);
    assert!(
        head.contains(&format!("Content-Length: {}", data.len())),
        "{head}"
    );
    let (status, body, _) = get(addr, "GET", PATH, None).await;
    assert_eq!(status, 200);
    assert_eq!(body, data);

    // Ranges, including one that crosses an article boundary (48 KiB).
    for (range, start, len) in [
        ("bytes=12345-52344", 12_345usize, 40_000usize),
        ("bytes=48000-48999", 48_000, 1_000),
        ("bytes=-1000", data.len() - 1_000, 1_000),
        ("bytes=150000-", 150_000, data.len() - 150_000),
    ] {
        let (status, body, _) = get(addr, "GET", PATH, Some(range)).await;
        assert_eq!(status, 206, "{range}");
        assert_eq!(body, data[start..start + len], "{range}");
    }
    let (status, _, head) = get(addr, "GET", PATH, Some("bytes=999999-")).await;
    assert_eq!(status, 416);
    assert!(head.contains(&format!("bytes */{}", data.len())), "{head}");
    assert_eq!(
        get(addr, "GET", "/complete/tv/Show/missing.mkv", None)
            .await
            .0,
        404
    );
}
