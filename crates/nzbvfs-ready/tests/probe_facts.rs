//! ED-2 done-when 1–2 (WI-5513): `nzbvfs probe`'s facts for fixture NZBs,
//! and that `size` and `inner_name` are what the ready tree serves for the
//! slot (PROPFIND size == Content-Range total == facts size).

mod common;

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use atlas::config::UsenetServer;
use common::*;
use nzbvfs_article::{
    ArticleError, ArticleSource, AtlasArticleSource, Decoded, MessageId, Presence, SizeHint,
    SourceConfig,
};
use nzbvfs_catalog::Catalog;
use nzbvfs_engine::Engine;
use nzbvfs_nzb::Nzb;
use nzbvfs_ready::facts::{self, Counted, ProbeFacts, ProbeFailure, ProbeOptions};
use nzbvfs_ready::{ReadyApi, ReadySync, SyncConfig};

type Probed = Engine<Counted<AtlasArticleSource>>;

fn probe_engine(nntp: &Nntp) -> (Arc<Probed>, Arc<AtomicU64>) {
    let mut server = UsenetServer::new("127.0.0.1", "fixture", "fixture", nntp.server.port());
    server.ssl = Some(false);
    server.compress = Some(false);
    server.connections = Some(4);
    let counted = Counted::new(AtlasArticleSource::with_config(
        &[server],
        SourceConfig::default(),
    ));
    let fetched = counted.counter();
    (
        Arc::new(Engine::with_default_capacity(Arc::new(counted))),
        fetched,
    )
}

async fn probe(nntp: &Nntp, nzb: &[u8]) -> Result<ProbeFacts, ProbeFailure> {
    let (engine, fetched) = probe_engine(nntp);
    let nzb = Nzb::parse_bytes(nzb).unwrap();
    facts::probe(engine, "probe", nzb, &ProbeOptions::default(), &fetched).await
}

async fn http(addr: std::net::SocketAddr, request: &str) -> (u16, String, Vec<u8>) {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let mut stream = tokio::net::TcpStream::connect(addr).await.unwrap();
    stream.write_all(request.as_bytes()).await.unwrap();
    let mut raw = Vec::new();
    stream.read_to_end(&mut raw).await.unwrap();
    let at = raw.windows(4).position(|w| w == b"\r\n\r\n").unwrap();
    let head = String::from_utf8_lossy(&raw[..at]).into_owned();
    let status = head.split_whitespace().nth(1).unwrap().parse().unwrap();
    (status, head, raw[at + 4..].to_vec())
}

/// Bind the slot the way nzbvault would after a probe (its facts' name and
/// size), serve the ready tree, and check PROPFIND size and the
/// Content-Range total against the facts.
async fn served_matches_facts(nntp: &Nntp, nzb: Vec<u8>, facts: &ProbeFacts, data: &[u8]) {
    let vault = Vault::new();
    let sha = vault.add_nzb(nzb);
    vault.bind(movie(
        "m1",
        "Heat",
        1995,
        &sha,
        &facts.inner_name,
        facts.size as usize,
    ));
    let engine = nntp.engine();
    let catalog = Catalog::open_in_memory().unwrap();
    let api: Arc<dyn ReadyApi> = vault.clone();
    let report = ReadySync::new(catalog.clone(), engine.clone(), api, SyncConfig::default())
        .sync_once()
        .await
        .unwrap();
    assert_eq!(report.bound, 1, "{report:?}");
    let (layout, _) = catalog.ready_nzb_layout(&sha).unwrap().unwrap();
    let bound = catalog.ready_slot("m1").unwrap().unwrap();
    assert_eq!(
        layout.members[bound.member_index as usize].name, facts.inner_name,
        "the slot serves the probed member"
    );
    assert_eq!(bound.size, facts.size as u64);

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(nzbvfs_http::serve(
        listener,
        Arc::new(nzbvfs_http::CatalogLibrary::new(
            catalog.clone(),
            engine.clone(),
            tokio::runtime::Handle::current(),
        )),
        nzbvfs_http::HttpConfig::default(),
    ));
    let (status, _, body) = http(
        addr,
        "PROPFIND /ready/Movies/Heat%20(1995)/Heat%20(1995).mkv HTTP/1.1\r\nHost: t\r\nDepth: 0\r\nConnection: close\r\n\r\n",
    )
    .await;
    let xml = String::from_utf8_lossy(&body);
    assert_eq!(status, 207, "{xml}");
    assert!(
        xml.contains(&format!(
            "<D:getcontentlength>{}</D:getcontentlength>",
            facts.size
        )),
        "PROPFIND size: {xml}"
    );
    let (status, head, body) = http(
        addr,
        "GET /ready/Movies/Heat%20(1995)/Heat%20(1995).mkv HTTP/1.1\r\nHost: t\r\nRange: bytes=0-99\r\nConnection: close\r\n\r\n",
    )
    .await;
    assert_eq!(status, 206, "{head}");
    let range = head
        .lines()
        .find(|l| l.to_ascii_lowercase().starts_with("content-range:"))
        .unwrap_or_else(|| panic!("no Content-Range: {head}"));
    assert!(
        range.trim_end().ends_with(&format!("/{}", facts.size)),
        "Content-Range total: {range}"
    );
    assert_eq!(body, data[..100]);
}

fn head_sha(data: &[u8]) -> String {
    sha_hex(&data[..data.len().min(64 * 1024)])
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_plain_posting_is_direct_and_its_facts_match_the_served_file() {
    let nntp = Nntp::start().await;
    let data = media_bytes(150 * 1024 + 17, 21);
    let (nzb, _) = post(
        &nntp.store,
        &[
            ("Heat.1995.1080p.nfo".into(), b"notes".to_vec()),
            ("Heat.1995.1080p.mkv".into(), data.clone()),
        ],
    );
    let facts = probe(&nntp, &nzb).await.unwrap();
    assert_eq!(facts.facts_version, 1);
    assert_eq!(
        facts.planner,
        format!("nzbvfs-{}", env!("CARGO_PKG_VERSION"))
    );
    assert_eq!(facts.kind, "direct");
    assert_eq!(facts.inner_name, "Heat.1995.1080p.mkv");
    assert_eq!(facts.container, "mkv");
    assert_eq!(facts.size, data.len() as i64);
    assert!(facts.video);
    assert_eq!(facts.head_sha256, head_sha(&data));
    assert!(facts.articles_read > 0, "{facts:?}");
    assert_eq!(facts.reason, None);
    served_matches_facts(&nntp, nzb, &facts, &data).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_obfuscated_rar_set_with_par2_is_rar_store_and_matches_the_served_file() {
    let nntp = Nntp::start().await;
    let tmp = tempfile::tempdir().unwrap();
    const INNER: &str = "Heat.1995.1080p.BluRay.x264.mkv";
    let data = media_bytes(130 * 1024 + 77, 22);
    let volumes: Vec<(String, Vec<u8>)> = nzbvfs_fixture::rar::rar5_volumes(INNER, &data, 3)
        .into_iter()
        .enumerate()
        .map(|(i, v)| (format!("Heat.1995.part{}.rar", i + 1), v))
        .collect();
    let par2 = par2_for(tmp.path(), "Heat.1995", &volumes);
    let mut posting: Vec<(String, Vec<u8>)> = volumes
        .iter()
        .enumerate()
        .map(|(i, (_, bytes))| {
            (
                format!("{:032x}", 0xA11CE_u128 * (i as u128 + 7)),
                bytes.clone(),
            )
        })
        .collect();
    posting.extend(par2.iter().enumerate().map(|(i, (_, bytes))| {
        (
            format!("{:032x}.par2", 0xB0B_u128 * (i as u128 + 11)),
            bytes.clone(),
        )
    }));
    let (nzb, _) = post(&nntp.store, &posting);
    let facts = probe(&nntp, &nzb).await.unwrap();
    assert_eq!(facts.kind, "rar_store", "{facts:?}");
    assert_eq!(facts.inner_name, INNER);
    assert_eq!(facts.size, data.len() as i64);
    assert_eq!(facts.head_sha256, head_sha(&data));
    served_matches_facts(&nntp, nzb, &facts, &data).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn no_video_member_is_unplayable_and_missing_articles_are_transient() {
    let nntp = Nntp::start().await;
    let (nzb, _) = post(
        &nntp.store,
        &[("setup.exe".into(), media_bytes(20 * 1024, 23))],
    );
    let facts = probe(&nntp, &nzb).await.unwrap();
    assert_eq!((facts.kind.as_str(), facts.video), ("unplayable", false));
    assert!(facts.reason.is_some() && facts.head_sha256.is_empty());
}

/// Counts STATs (`exists`), so a test can see the intake check did not run.
struct Statted<S> {
    inner: S,
    stats: Arc<AtomicU64>,
}

impl<S: ArticleSource> ArticleSource for Statted<S> {
    async fn fetch(&self, id: &MessageId, hint: SizeHint) -> Result<Decoded, ArticleError> {
        self.inner.fetch(id, hint).await
    }

    async fn exists(&self, id: &MessageId) -> Presence {
        self.stats.fetch_add(1, Ordering::Relaxed);
        self.inner.exists(id).await
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_plain_mkv_probe_runs_no_stats_even_with_a_middle_article_gone() {
    let nntp = Nntp::start().await;
    // No PAR2 and a middle article gone: the old intake check escalated to a
    // full STAT pass and refused it. The probe now reads only what it needs.
    let data = media_bytes(400 * 1024, 24);
    let (nzb, posted) = post(&nntp.store, &[("Broken.mkv".into(), data.clone())]);
    nntp.store
        .remove(&posted[0].articles[posted[0].articles.len() / 2].message_id)
        .unwrap();
    let mut server = UsenetServer::new("127.0.0.1", "fixture", "fixture", nntp.server.port());
    server.ssl = Some(false);
    server.compress = Some(false);
    server.connections = Some(4);
    let stats = Arc::new(AtomicU64::new(0));
    let counted = Counted::new(Statted {
        inner: AtlasArticleSource::with_config(&[server], SourceConfig::default()),
        stats: stats.clone(),
    });
    let fetched = counted.counter();
    let engine = Arc::new(Engine::with_default_capacity(Arc::new(counted)));
    let nzb = Nzb::parse_bytes(&nzb).unwrap();
    let facts = facts::probe(engine, "probe", nzb, &ProbeOptions::default(), &fetched)
        .await
        .unwrap();
    assert_eq!(facts.kind, "direct", "{facts:?}");
    assert_eq!(facts.size, data.len() as i64);
    assert_eq!(stats.load(Ordering::Relaxed), 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn no_head_hash_leaves_it_empty() {
    let nntp = Nntp::start().await;
    let data = media_bytes(10 * 1024, 25);
    let (nzb, _) = post(&nntp.store, &[("Small.mp4".into(), data.clone())]);
    let (engine, fetched) = probe_engine(&nntp);
    let options = ProbeOptions {
        head_hash: false,
        ..ProbeOptions::default()
    };
    let facts = facts::probe(
        engine,
        "p",
        Nzb::parse_bytes(&nzb).unwrap(),
        &options,
        &fetched,
    )
    .await
    .unwrap();
    assert_eq!(
        (facts.kind.as_str(), facts.container.as_str()),
        ("direct", "mp4")
    );
    assert!(facts.head_sha256.is_empty());
    // Under 64 KiB the head is the whole file.
    let facts = probe(&nntp, &nzb).await.unwrap();
    assert_eq!(facts.head_sha256, sha_hex(&data));
}
