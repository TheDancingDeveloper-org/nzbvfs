//! WI-4498: after intake, a probe-shaped read pattern fetches no article.

use std::fs;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use atlas::config::UsenetServer;
use nzbvfs_article::{ArticleError, AtlasArticleSource, Decoded, SizeHint, SourceConfig};
use nzbvfs_engine::probe::ProbeStore;
use nzbvfs_engine::{ByteSource, Engine, MessageId};
use nzbvfs_fixture::fixture::{FixtureKind, FixtureOptions, generate};
use nzbvfs_fixture::nntp::{MockNntpServer, MockServerConfig};
use nzbvfs_fixture::yenc::PostOptions;
use nzbvfs_nzb::Nzb;

const MEDIA: &str = "Episode.S01E01.mkv";

/// Counts every article fetch that reaches the real source.
struct Counting {
    inner: AtlasArticleSource,
    fetches: AtomicUsize,
}

impl ByteSource for Counting {
    fn fetch(
        &self,
        id: &MessageId,
        hint: SizeHint,
    ) -> impl std::future::Future<Output = Result<Decoded, ArticleError>> + Send {
        self.fetches.fetch_add(1, Ordering::SeqCst);
        nzbvfs_article::ArticleSource::fetch(&self.inner, id, hint)
    }
}

fn element(id: &[u8], body: &[u8]) -> Vec<u8> {
    let mut out = id.to_vec();
    // 8-byte size vint
    out.push(0x01);
    out.extend_from_slice(&(body.len() as u64).to_be_bytes()[1..]);
    out.extend_from_slice(body);
    out
}

/// A Matroska file: header, SeekHead -> Cues, Info, Tracks, a large Cluster
/// of filler, then Cues at the end. Returns the bytes and the Cues offset.
fn synthetic_mkv(cluster_len: usize) -> (Vec<u8>, usize) {
    let ebml = element(
        &[0x1A, 0x45, 0xDF, 0xA3],
        &[0x42, 0x82, 0x84, b'w', b'e', b'b', b'm'],
    );
    let info = element(&[0x15, 0x49, 0xA9, 0x66], &[1; 40]);
    let tracks = element(&[0x16, 0x54, 0xAE, 0x6B], &[2; 120]);
    let cluster = element(&[0x1F, 0x43, 0xB6, 0x75], &vec![0xAB; cluster_len]);
    let cues = element(&[0x1C, 0x53, 0xBB, 0x6B], &[3; 3000]);
    // SeekHead has a fixed size so Cues' offset is computable up front.
    let seek_len = 4 + 8 + (2 + 8 + (2 + 8 + 4) + (2 + 8 + 8));
    let seg_hdr = 4 + 8;
    let cues_at_segment = seek_len + info.len() + tracks.len() + cluster.len();
    let seek_entry = {
        let mut body = element(&[0x53, 0xAB], &[0x1C, 0x53, 0xBB, 0x6B]);
        body.extend(element(
            &[0x53, 0xAC],
            &(cues_at_segment as u64).to_be_bytes(),
        ));
        element(&[0x4D, 0xBB], &body)
    };
    let seekhead = element(&[0x11, 0x4D, 0x9B, 0x74], &seek_entry);
    assert_eq!(seekhead.len(), seek_len);
    let mut segment_body = seekhead;
    segment_body.extend(info);
    segment_body.extend(tracks);
    segment_body.extend(cluster);
    segment_body.extend(&cues);
    let segment = element(&[0x18, 0x53, 0x80, 0x67], &segment_body);
    let mut file = ebml;
    let cues_abs = file.len() + seg_hdr + cues_at_segment;
    file.extend(segment);
    assert_eq!(&file[cues_abs..cues_abs + 4], &[0x1C, 0x53, 0xBB, 0x6B]);
    (file, cues_abs)
}

fn server(port: u16) -> UsenetServer {
    let mut s = UsenetServer::new("127.0.0.1", "fixture", "fixture", port);
    s.ssl = Some(false);
    s.compress = Some(false);
    s.connections = Some(2);
    s.priority = 1;
    s
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn probe_shaped_reads_after_intake_fetch_nothing_and_survive_restart() {
    let (data, cues_at) = synthetic_mkv(4 * 1024 * 1024);
    let tmp = tempfile::tempdir().unwrap();
    let media = tmp.path().join(MEDIA);
    fs::write(&media, &data).unwrap();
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
    let mock = MockNntpServer::start(fixture.store.clone(), MockServerConfig::default())
        .await
        .unwrap();
    let source = Arc::new(Counting {
        inner: AtlasArticleSource::with_config(&[server(mock.port())], SourceConfig::default()),
        fetches: AtomicUsize::new(0),
    });

    let probe_dir = tmp.path().join("probe");
    let store = Arc::new(ProbeStore::open(&probe_dir, 2 * 1024 * 1024, 64 * 1024 * 1024).unwrap());
    let engine = Engine::with_default_capacity(source.clone()).with_probe_store(store.clone());
    let opened = engine.open("rel", &nzb).await.unwrap();
    engine.wait_probes().await;
    let after_intake = source.fetches.load(Ordering::SeqCst);
    assert!(after_intake > 0, "intake read the articles once");
    assert!(
        store.used_bytes() <= 2 * 1024 * 1024,
        "per-member bound holds"
    );

    // A probe's reads: head, an index seek to Cues, and the tail.
    let size = data.len();
    let check = |member: Arc<nzbvfs_engine::Member<Counting>>| {
        let data = data.clone();
        async move {
            for (at, len) in [
                (0usize, 64 * 1024),
                (cues_at, 3000),
                (size - 64 * 1024, 64 * 1024),
            ] {
                let mut buf = vec![0u8; len];
                let n = member.read_at(at as u64, &mut buf).await.unwrap();
                assert_eq!(&buf[..n], &data[at..at + n]);
            }
        }
    };
    check(opened.member(0).unwrap().clone()).await;
    assert_eq!(
        source.fetches.load(Ordering::SeqCst),
        after_intake,
        "probe-shaped reads fetched no article"
    );

    // A read in the middle is not cached and does fetch.
    let mut buf = vec![0u8; 4096];
    opened
        .member(0)
        .unwrap()
        .read_at(2 * 1024 * 1024, &mut buf)
        .await
        .unwrap();
    assert!(source.fetches.load(Ordering::SeqCst) > after_intake);

    // Restart: a fresh store over the same directory and a fresh engine that
    // reopens from the stored layout serve the probe reads with zero fetches.
    let layout = opened.layout().clone();
    drop((engine, store));
    let store = Arc::new(ProbeStore::open(&probe_dir, 2 * 1024 * 1024, 64 * 1024 * 1024).unwrap());
    let source2 = Arc::new(Counting {
        inner: AtlasArticleSource::with_config(&[server(mock.port())], SourceConfig::default()),
        fetches: AtomicUsize::new(0),
    });
    let engine = Engine::with_default_capacity(source2.clone()).with_probe_store(store);
    let reopened = engine.reopen("rel", layout, None).unwrap();
    for (at, len) in [
        (0usize, 64 * 1024),
        (cues_at, 3000),
        (size - 64 * 1024, 64 * 1024),
    ] {
        let mut buf = vec![0u8; len];
        let n = reopened
            .member(0)
            .unwrap()
            .read_at(at as u64, &mut buf)
            .await
            .unwrap();
        assert_eq!(&buf[..n], &data[at..at + n]);
    }
    assert_eq!(
        source2.fetches.load(Ordering::SeqCst),
        0,
        "restart kept the cache"
    );
}
