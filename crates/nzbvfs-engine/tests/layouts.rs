//! T7, T8, T9 and the intake/reopen rules, over the in-process fixture.
//!
//! Every article is served by `nzbvfs-fixture`'s mock NNTP server and decoded
//! by the real `nzbvfs-article` source; nothing leaves the process. The member
//! bytes are compared with the source media, so "byte-exact" is the claim the
//! test actually makes.

use std::fs;
use std::sync::Arc;

use atlas::config::UsenetServer;
use nzbvfs_article::{AtlasArticleSource, SourceConfig};
use nzbvfs_engine::{
    Container, DEFAULT_MAX_OPEN, Engine, Layout, OpenError, ReleaseKind, classify,
};
use nzbvfs_fixture::article::ArticleStore;
use nzbvfs_fixture::fixture::{FixtureKind, FixtureOptions, generate};
use nzbvfs_fixture::nntp::{MockNntpServer, MockServerConfig};
use nzbvfs_fixture::nzb::{self, NzbFile};
use nzbvfs_fixture::yenc::{self, PostOptions};
use nzbvfs_nzb::Nzb;

/// The password every encrypted-RAR5 fixture set uses.
const ENCRYPTED_PASSWORD: &str = "hunter2";

const MEDIA: &str = "Episode.S01E01.mkv";
const POSTER: &str = "fixture <fixture@nzbvfs.invalid>";
const DATE: &str = "Wed, 18 Nov 2026 00:00:00 +0000";

fn media_bytes(len: usize) -> Vec<u8> {
    (0..len)
        .map(|n| {
            let mixed = n
                .wrapping_mul(2_654_435_761)
                .rotate_left(13)
                .wrapping_add(n >> 3);
            (mixed >> 11) as u8
        })
        .collect()
}

fn server_config(port: u16) -> UsenetServer {
    let mut server = UsenetServer::new("127.0.0.1", "fixture", "fixture", port);
    server.ssl = Some(false);
    server.compress = Some(false);
    server.connections = Some(2);
    server.priority = 1;
    server
}

struct Harness {
    _tmp: tempfile::TempDir,
    data: Vec<u8>,
    nzb: Nzb,
    source: Arc<AtlasArticleSource>,
    _server: MockNntpServer,
}

async fn harness(kind: FixtureKind, data: Vec<u8>) -> Harness {
    harness_with(
        kind,
        data,
        PostOptions {
            article_size: 48 * 1024,
            ..Default::default()
        },
    )
    .await
}

async fn harness_with(kind: FixtureKind, data: Vec<u8>, post: PostOptions) -> Harness {
    let tmp = tempfile::tempdir().unwrap();
    let media = tmp.path().join(MEDIA);
    fs::write(&media, &data).unwrap();
    let fixture = generate(
        &media,
        &tmp.path().join("fixture"),
        &FixtureOptions {
            kinds: vec![kind],
            post,
            ..Default::default()
        },
    )
    .unwrap();
    let release = fixture.release(kind).unwrap();
    let nzb = Nzb::open(&release.nzb).unwrap();
    let server = MockNntpServer::start(fixture.store.clone(), MockServerConfig::default())
        .await
        .unwrap();
    let source = Arc::new(AtlasArticleSource::with_config(
        &[server_config(server.port())],
        SourceConfig::default(),
    ));
    Harness {
        _tmp: tmp,
        data,
        nzb,
        source,
        _server: server,
    }
}

async fn assert_byte_exact(kind: FixtureKind) {
    let data = media_bytes(200 * 1024);
    let harness = harness(kind, data.clone()).await;
    let engine = Engine::with_default_capacity(harness.source.clone());
    let release = engine.open(kind.as_str(), &harness.nzb).await.unwrap();

    let expected_container = match kind {
        FixtureKind::Rar5 => Container::Rar5,
        FixtureKind::Rar4 => Container::Rar4,
        FixtureKind::Sevenz | FixtureKind::SevenzMulti | FixtureKind::SevenzCompressed => {
            Container::SevenZip
        }
        FixtureKind::Plain => Container::Plain,
    };
    assert_eq!(release.layout().container, expected_container);

    let member = release.member(0).unwrap();
    assert_eq!(member.name(), MEDIA);
    assert_eq!(member.size(), data.len() as u64);
    member
        .layout()
        .chunks
        .iter()
        .try_for_each(|chunk| {
            assert!(chunk.data_start + chunk.len <= release.layout().volumes[chunk.volume].length);
            Ok::<(), ()>(())
        })
        .unwrap();

    let sum: u64 = member.layout().chunks.iter().map(|chunk| chunk.len).sum();
    assert_eq!(sum, member.size(), "chunks sum to the member size");
    release.layout().validate().unwrap();

    let mut whole = vec![0u8; data.len()];
    let read = member.read_at(0, &mut whole).await.unwrap();
    assert_eq!(read, data.len());
    assert_eq!(whole, data, "{kind:?} member is byte-exact");

    // A seek that straddles the first volume boundary, the last byte, and a
    // read that ends past the member all go through the same flat space.
    let chunks = &member.layout().chunks;
    let boundary = usize::try_from(chunks[0].len).unwrap();
    let at = if chunks.len() > 1 && boundary + 100 <= data.len() {
        boundary - 100
    } else {
        data.len() / 2
    };
    let mut across = vec![0u8; 200];
    member.read_at(at as u64, &mut across).await.unwrap();
    assert_eq!(across, data[at..at + 200], "{kind:?} crosses a volume");

    let mut last = [0u8; 1];
    member
        .read_at(data.len() as u64 - 1, &mut last)
        .await
        .unwrap();
    assert_eq!(last[0], data[data.len() - 1]);

    let mut tail = vec![0u8; 100];
    let read = member
        .read_at(data.len() as u64 - 50, &mut tail)
        .await
        .unwrap();
    assert_eq!(read, 50, "a read is clamped at the member end");
    assert_eq!(&tail[..read], &data[data.len() - 50..]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn t7_rar5_three_volume_layout_is_byte_exact() {
    let data = media_bytes(200 * 1024);
    let harness = harness(FixtureKind::Rar5, data.clone()).await;
    let engine = Engine::with_default_capacity(harness.source.clone());
    let release = engine.open("t7", &harness.nzb).await.unwrap();

    assert_eq!(release.layout().volumes.len(), 3);
    let chunks = &release.member(0).unwrap().layout().chunks;
    assert_eq!(chunks.len(), 3, "one chunk per RAR5 volume");
    // The fixture writes the same file header on the first two volumes; the
    // last one also carries the whole-member CRC, so its data starts four
    // bytes later. The walker must see each volume's own header.
    assert_eq!(chunks[0].data_start, chunks[1].data_start);
    assert_eq!(chunks[2].data_start, chunks[0].data_start + 4);
    assert!(chunks.iter().all(|chunk| chunk.len > 0));
    let sum: u64 = chunks.iter().map(|chunk| chunk.len).sum();
    assert_eq!(sum, data.len() as u64);

    assert_byte_exact(FixtureKind::Rar5).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn t8_rar4_sevenz_and_plain_layouts_are_byte_exact() {
    assert_byte_exact(FixtureKind::Rar4).await;
    assert_byte_exact(FixtureKind::Sevenz).await;
    assert_byte_exact(FixtureKind::Plain).await;

    // The 7z chunk starts after the 32-byte start header; the plain chunk is
    // the whole posted file.
    let sevenz = harness(FixtureKind::Sevenz, media_bytes(64 * 1024)).await;
    let release = Engine::with_default_capacity(sevenz.source.clone())
        .open("7z", &sevenz.nzb)
        .await
        .unwrap();
    let chunk = release.member(0).unwrap().layout().chunks[0];
    assert_eq!(chunk.data_start, 32);

    let plain = harness(FixtureKind::Plain, media_bytes(64 * 1024)).await;
    let release = Engine::with_default_capacity(plain.source.clone())
        .open("plain", &plain.nzb)
        .await
        .unwrap();
    let chunk = release.member(0).unwrap().layout().chunks[0];
    assert_eq!(chunk.data_start, 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn wi4516_multi_volume_7z_maps_through_zipfast_and_is_byte_exact() {
    assert_byte_exact(FixtureKind::SevenzMulti).await;

    let data = media_bytes(200 * 1024 + 5);
    let harness = harness(FixtureKind::SevenzMulti, data.clone()).await;
    let release = Engine::with_default_capacity(harness.source.clone())
        .open("7z-multi", &harness.nzb)
        .await
        .unwrap();
    assert_eq!(release.layout().volumes.len(), 3);
    let chunks = &release.member(0).unwrap().layout().chunks;
    assert!(chunks.len() >= 2, "the member crosses volumes: {chunks:?}");
    assert_eq!(chunks[0].data_start, 32);
    assert_eq!(chunks.iter().map(|c| c.len).sum::<u64>(), data.len() as u64);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn wi4516_compressed_7z_is_refused_with_the_reason() {
    let harness = harness(FixtureKind::SevenzCompressed, media_bytes(64 * 1024)).await;
    let error = Engine::with_default_capacity(harness.source.clone())
        .open("7z-compressed", &harness.nzb)
        .await
        .err()
        .expect("a compressed 7z must not open");
    assert!(
        matches!(&error, OpenError::Unsupported { reason } if reason.contains("compressed")),
        "expected a compressed-member refusal, got {error}"
    );
}

/// Post `files` (name, bytes) as they are named and try to open the release.
async fn open_posted_named(
    files: &[(String, Vec<u8>)],
) -> (
    Result<Arc<nzbvfs_engine::Release<AtlasArticleSource>>, OpenError>,
    MockNntpServer,
) {
    let tmp = tempfile::tempdir().unwrap();
    let store = ArticleStore::new();
    let mut nzb_files = Vec::new();
    for (name, bytes) in files {
        let posted = yenc::post_file(name, bytes, &PostOptions::default(), &mut |article| {
            store.insert(article)
        });
        nzb_files.push(NzbFile::from_posted(POSTER, DATE, &posted));
    }
    let nzb_path = tmp.path().join("named.nzb");
    nzb::write(&nzb_path, &nzb_files).unwrap();
    let nzb = Nzb::open(&nzb_path).unwrap();
    let server = MockNntpServer::start(store, MockServerConfig::default())
        .await
        .unwrap();
    let source = Arc::new(AtlasArticleSource::with_config(
        &[server_config(server.port())],
        SourceConfig::default(),
    ));
    let opened = Engine::with_default_capacity(source)
        .open("named", &nzb)
        .await;
    (opened, server)
}

fn sevenz_parts(volumes: Vec<Vec<u8>>, numbers: &[usize]) -> Vec<(String, Vec<u8>)> {
    numbers
        .iter()
        .map(|n| (format!("Movie.2026.7z.{n:03}"), volumes[n - 1].clone()))
        .collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn wi4516_encrypted_7z_member_is_refused_as_unsupported() {
    let archive =
        nzbvfs_fixture::sevenz::sevenz_encrypted_member("movie.mkv", &media_bytes(64 * 1024));
    let (opened, _server) = open_posted_named(&[("Movie.2026.7z".into(), archive)]).await;
    let error = opened.err().expect("an encrypted 7z member must not open");
    assert!(
        matches!(&error, OpenError::Unsupported { reason } if reason.contains("encrypted")),
        "expected an encrypted-member refusal, got {error}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn wi4516_encrypted_7z_header_is_refused() {
    let archive = nzbvfs_fixture::sevenz::sevenz_encrypted_header(&media_bytes(64 * 1024));
    let (opened, _server) = open_posted_named(&[("Movie.2026.7z".into(), archive)]).await;
    let error = opened.err().expect("an encrypted 7z header must not open");
    assert!(
        matches!(&error, OpenError::Unsupported { reason } if reason.contains("encrypted")),
        "expected an encrypted-header refusal, got {error}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn wi4516_7z_set_with_a_gap_is_refused_for_the_gap() {
    let volumes = nzbvfs_fixture::sevenz::sevenz_volumes("movie.mkv", &media_bytes(200 * 1024), 3);
    let (opened, _server) = open_posted_named(&sevenz_parts(volumes, &[1, 3])).await;
    let error = opened.err().expect("a 7z set with a gap must not open");
    assert!(
        error.to_string().contains("missing volume 002"),
        "expected the gap to be named, got {error}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn wi4516_7z_set_without_its_last_volume_is_refused_for_the_header() {
    let volumes = nzbvfs_fixture::sevenz::sevenz_volumes("movie.mkv", &media_bytes(200 * 1024), 3);
    let (opened, _server) = open_posted_named(&sevenz_parts(volumes, &[1, 2])).await;
    let error = opened
        .err()
        .expect("a 7z set without its header must not open");
    assert!(
        error.to_string().contains("header needs volume"),
        "expected the unavailable header to be named, got {error}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn t9_a_short_last_volume_is_a_size_mismatch() {
    let tmp = tempfile::tempdir().unwrap();
    let data = media_bytes(120 * 1024);
    let mut volumes = nzbvfs_fixture::rar::rar5_volumes(MEDIA, &data, 3);
    let last = volumes.last_mut().unwrap();
    let end_block = last.split_off(last.len() - 7);
    last.truncate(last.len() - 32); // keep the file header's data_len; lose bytes
    last.extend_from_slice(&end_block);

    let store = ArticleStore::new();
    let mut files = Vec::new();
    for (index, bytes) in volumes.iter().enumerate() {
        let name = format!("Episode.S01E01.part{}.rar", index + 1);
        let posted = yenc::post_file(&name, bytes, &PostOptions::default(), &mut |article| {
            store.insert(article)
        });
        files.push(NzbFile::from_posted(POSTER, DATE, &posted));
    }
    let nzb_path = tmp.path().join("short.nzb");
    nzb::write(&nzb_path, &files).unwrap();
    let nzb = Nzb::open(&nzb_path).unwrap();
    let server = MockNntpServer::start(store, MockServerConfig::default())
        .await
        .unwrap();
    let source = Arc::new(AtlasArticleSource::with_config(
        &[server_config(server.port())],
        SourceConfig::default(),
    ));

    let error = Engine::with_default_capacity(source)
        .open("short", &nzb)
        .await
        .err()
        .expect("a short last volume must not open");
    assert!(
        matches!(error, OpenError::SizeMismatch { .. }),
        "expected SizeMismatch, got {error}"
    );
    drop(server);

    // A layout whose chunks do not sum to the member size is refused too,
    // even when it comes from the catalogue rather than from NNTP.
    let mut layout = Layout::new(Container::Plain);
    layout.volumes.push(nzbvfs_engine::VolumeLayout {
        name: "x".into(),
        length: 10,
        segments: vec![nzbvfs_engine::SegmentRef {
            message_id: "<a@b>".into(),
            number: 1,
            encoded_bytes: 12,
        }],
    });
    layout.members.push(nzbvfs_engine::MemberLayout {
        name: "x".into(),
        size: 9,
        chunks: vec![nzbvfs_engine::Chunk {
            volume: 0,
            data_start: 0,
            len: 8,
            iv: None,
        }],
    });
    assert!(matches!(
        layout.validate(),
        Err(OpenError::SizeMismatch { .. })
    ));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn releases_are_classified_by_name_and_first_article() {
    let cases = [
        (FixtureKind::Rar5, ReleaseKind::Rar5),
        (FixtureKind::Rar4, ReleaseKind::Rar4),
        (FixtureKind::Sevenz, ReleaseKind::SevenZip),
        (FixtureKind::Plain, ReleaseKind::Plain),
    ];
    for (kind, expected) in cases {
        let harness = harness(kind, media_bytes(32 * 1024)).await;
        let actual = classify(&harness.nzb, harness.source.as_ref())
            .await
            .unwrap();
        assert_eq!(actual, expected, "{kind:?}");
    }

    // A PAR2-only post is parity, decided from its name and Atlas's parser.
    let tmp = tempfile::tempdir().unwrap();
    let media = tmp.path().join(MEDIA);
    let data = media_bytes(8 * 1024);
    fs::write(&media, &data).unwrap();
    let fixture = generate(
        &media,
        &tmp.path().join("fixture"),
        &FixtureOptions {
            kinds: vec![FixtureKind::Plain],
            post: PostOptions::default(),
            ..Default::default()
        },
    )
    .unwrap();
    let release = fixture.release(FixtureKind::Plain).unwrap();
    let par2: Vec<NzbFile> = release
        .posted
        .iter()
        .filter(|posted| posted.name.ends_with(".par2"))
        .map(|posted| NzbFile::from_posted(POSTER, DATE, posted))
        .collect();
    assert!(!par2.is_empty(), "the fixture posts PAR2 volumes");
    let par2_nzb = Nzb::parse_str(&nzb::render(&par2)).unwrap();
    let server = MockNntpServer::start(fixture.store.clone(), MockServerConfig::default())
        .await
        .unwrap();
    let source = Arc::new(AtlasArticleSource::with_config(
        &[server_config(server.port())],
        SourceConfig::default(),
    ));
    assert_eq!(
        classify(&par2_nzb, source.as_ref()).await.unwrap(),
        ReleaseKind::Par2
    );

    // An NZB with only a sidecar is "other"; it is not fetched at all.
    let store = ArticleStore::new();
    let posted = yenc::post_file(
        "Show.S01E01.nfo",
        b"notes",
        &PostOptions::default(),
        &mut |article| store.insert(article),
    );
    let files = [NzbFile::from_posted(POSTER, DATE, &posted)];
    let other_nzb = Nzb::parse_str(&nzb::render(&files)).unwrap();
    assert_eq!(
        classify(&other_nzb, source.as_ref()).await.unwrap(),
        ReleaseKind::Other
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn encrypted_or_compressed_rar4_is_refused_at_intake() {
    for (method, password, needle) in [(0x30u8, true, "encrypted"), (0x31, false, "compressed")] {
        let tmp = tempfile::tempdir().unwrap();
        let data = media_bytes(16 * 1024);
        let mut volume = nzbvfs_fixture::rar::rar4_volumes(MEDIA, &data, 1)
            .pop()
            .unwrap();
        patch_rar4(&mut volume, method, password);

        let store = ArticleStore::new();
        let posted = yenc::post_file(
            "Episode.S01E01.rar",
            &volume,
            &PostOptions::default(),
            &mut |article| store.insert(article),
        );
        let files = [NzbFile::from_posted(POSTER, DATE, &posted)];
        let nzb_path = tmp.path().join("bad.nzb");
        nzb::write(&nzb_path, &files).unwrap();
        let nzb = Nzb::open(&nzb_path).unwrap();
        let server = MockNntpServer::start(store, MockServerConfig::default())
            .await
            .unwrap();
        let source = Arc::new(AtlasArticleSource::with_config(
            &[server_config(server.port())],
            SourceConfig::default(),
        ));
        let error = Engine::with_default_capacity(source)
            .open("bad", &nzb)
            .await
            .err()
            .expect("a compressed or encrypted member must not open");
        assert!(
            matches!(error, OpenError::Unsupported { .. }),
            "expected Unsupported, got {error}"
        );
        assert!(error.to_string().contains(needle), "{error}");
        drop(server);
    }
}

fn patch_rar4(volume: &mut [u8], method: u8, password: bool) {
    let header = 7 + 13; // marker + main header
    let flags_at = header + 3;
    let mut flags = u16::from_le_bytes(volume[flags_at..flags_at + 2].try_into().unwrap());
    if password {
        flags |= 0x0004;
    }
    volume[flags_at..flags_at + 2].copy_from_slice(&flags.to_le_bytes());
    volume[header + 25] = method;
    let size = usize::from(u16::from_le_bytes(
        volume[header + 5..header + 7].try_into().unwrap(),
    ));
    let crc =
        (nzbvfs_engine::atlas::parity::crc32(&volume[header + 2..header + size]) & 0xffff) as u16;
    volume[header..header + 2].copy_from_slice(&crc.to_le_bytes());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_stored_layout_reopens_without_any_nntp() {
    let harness = harness(FixtureKind::Rar5, media_bytes(160 * 1024)).await;
    let engine = Engine::with_default_capacity(harness.source.clone());
    let release = engine.open("live", &harness.nzb).await.unwrap();
    let json = release.layout().to_json().unwrap();

    let before = harness.source.metrics().fetch;
    let stored = Layout::from_json(&json).unwrap();
    let reopened = engine.reopen("restart", stored, None).unwrap();
    assert_eq!(
        harness.source.metrics().fetch,
        before,
        "reopen must cost no NNTP"
    );
    assert_eq!(reopened.layout(), release.layout());

    let mut got = vec![0u8; 64 * 1024];
    let read = reopened
        .member(0)
        .unwrap()
        .read_at(1000, &mut got)
        .await
        .unwrap();
    assert_eq!(&got[..read], &harness.data[1000..1000 + read]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_member_cache_is_bounded_and_a_hit_costs_no_nntp() {
    assert_eq!(DEFAULT_MAX_OPEN, 16);
    let harness = harness(FixtureKind::Rar5, media_bytes(96 * 1024)).await;
    let engine = Engine::new(harness.source.clone(), 1);
    assert_eq!(engine.max_open(), 1);

    let first = engine.open("a", &harness.nzb).await.unwrap();
    assert_eq!(engine.cached_members(), 1);
    let after_open = harness.source.metrics().fetch;

    let again = engine.open("a", &harness.nzb).await.unwrap();
    assert_eq!(
        harness.source.metrics().fetch,
        after_open,
        "a cache hit must not touch NNTP"
    );
    assert_eq!(again.layout(), first.layout());

    engine.open("b", &harness.nzb).await.unwrap();
    assert_eq!(engine.cached_members(), 1, "capacity 1 evicts the first");
}

/// The capacity counts releases, not members (WI-6419): a release with more
/// members than the capacity stays open whole.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_release_with_more_members_than_the_capacity_stays_open() {
    let harness = harness(FixtureKind::Rar5, media_bytes(96 * 1024)).await;
    let opened = Engine::with_default_capacity(harness.source.clone())
        .open("one", &harness.nzb)
        .await
        .unwrap();
    let mut layout = Layout::from_json(&opened.layout().to_json().unwrap()).unwrap();
    let member = layout.members[0].clone();
    layout.members = vec![member; 3];

    let engine = Engine::new(harness.source.clone(), 1);
    let first = engine.reopen("pack", layout.clone(), None).unwrap();
    assert_eq!(engine.cached_members(), 3);
    let again = engine.reopen("pack", layout, None).unwrap();
    assert!(Arc::ptr_eq(&first.members()[0], &again.members()[0]));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn asking_for_a_repair_state_does_not_change_the_eviction_order() {
    let harness = harness(FixtureKind::Rar5, media_bytes(96 * 1024)).await;
    let engine = Engine::new(harness.source.clone(), 2);
    engine.open("a", &harness.nzb).await.unwrap();
    engine.open("b", &harness.nzb).await.unwrap();
    assert!(engine.repair_state("a").is_some());
    engine.open("c", &harness.nzb).await.unwrap();
    assert!(!engine.is_open("a"), "a was still the least recently used");
    assert!(engine.is_open("b"));
}

/// Post a set of files as their own NZB and serve them from the mock NNTP.
async fn post_set(
    tmp: &std::path::Path,
    files: Vec<(String, Vec<u8>)>,
) -> (Arc<AtlasArticleSource>, MockNntpServer, Nzb) {
    let store = ArticleStore::new();
    let mut nzb_files = Vec::new();
    for (name, bytes) in files {
        let posted = yenc::post_file(&name, &bytes, &PostOptions::default(), &mut |article| {
            store.insert(article)
        });
        nzb_files.push(NzbFile::from_posted(POSTER, DATE, &posted));
    }
    let path = tmp.join("posted.nzb");
    nzb::write(&path, &nzb_files).unwrap();
    let nzb = Nzb::open(&path).unwrap();
    let server = MockNntpServer::start(store, MockServerConfig::default())
        .await
        .unwrap();
    let source = Arc::new(AtlasArticleSource::with_config(
        &[server_config(server.port())],
        SourceConfig::default(),
    ));
    (source, server, nzb)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn five_uniform_rar4_volumes_assume_the_unprobed_middles() {
    let tmp = tempfile::tempdir().unwrap();
    let data = media_bytes(300 * 1024);
    let volumes = nzbvfs_fixture::rar::rar4_volumes(MEDIA, &data, 5);
    let files = volumes
        .into_iter()
        .enumerate()
        .map(|(index, bytes)| (format!("Episode.S01E01.part{}.rar", index + 1), bytes))
        .collect();
    let (source, server, nzb) = post_set(tmp.path(), files).await;

    let release = Engine::with_default_capacity(source)
        .open("five", &nzb)
        .await
        .unwrap();
    assert_eq!(release.layout().volumes.len(), 5);
    assert_eq!(release.member(0).unwrap().layout().chunks.len(), 5);

    // Volumes 2 and 3 were never probed on this path, so their length is the
    // uniform-middle assumption. The read proves the assumption right.
    let mut got = vec![0u8; data.len()];
    let read = release
        .member(0)
        .unwrap()
        .read_at(0, &mut got)
        .await
        .unwrap();
    assert_eq!(read, data.len());
    assert_eq!(got, data);
    drop(server);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn unprobed_middle_volume_with_extra_extent_bytes_is_refused_on_read() {
    let tmp = tempfile::tempdir().unwrap();
    let data = media_bytes(300 * 1024);
    let mut volumes = nzbvfs_fixture::rar::rar4_volumes(MEDIA, &data, 5);
    // Volume 2 is never probed: its length is inferred from its neighbours.
    // Give it trailing bytes its inferred length does not account for.
    volumes[2].extend_from_slice(&[0u8; 7]);
    let files = volumes
        .into_iter()
        .enumerate()
        .map(|(index, bytes)| (format!("Episode.S01E01.part{}.rar", index + 1), bytes))
        .collect();
    let (source, server, nzb) = post_set(tmp.path(), files).await;

    let release = Engine::with_default_capacity(source)
        .open("five-bad-middle", &nzb)
        .await
        .unwrap();
    let mut got = vec![0u8; data.len()];
    let result = release.member(0).unwrap().read_at(0, &mut got).await;
    assert!(
        matches!(&result, Err(nzbvfs_engine::ReadError::InvalidLayout { detail }) if detail.contains("inferred length")),
        "{result:?}"
    );
    drop(server);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn five_rar5_volumes_fall_back_to_walking_every_head() {
    let tmp = tempfile::tempdir().unwrap();
    let data = media_bytes(300 * 1024);
    let volumes = nzbvfs_fixture::rar::rar5_volumes(MEDIA, &data, 5);
    // The last volume carries the whole-member CRC, so its data starts four
    // bytes later than the first two. The probe set therefore disagrees and
    // the engine must walk every volume's head rather than assume a middle.
    let files = volumes
        .into_iter()
        .enumerate()
        .map(|(index, bytes)| (format!("Episode.S01E01.part{}.rar", index + 1), bytes))
        .collect();
    let (source, server, nzb) = post_set(tmp.path(), files).await;

    let release = Engine::with_default_capacity(source)
        .open("five-rar5", &nzb)
        .await
        .unwrap();
    let chunks = &release.member(0).unwrap().layout().chunks;
    assert_eq!(chunks.len(), 5);
    assert_eq!(chunks[4].data_start, chunks[0].data_start + 4);

    let mut got = vec![0u8; data.len()];
    let read = release
        .member(0)
        .unwrap()
        .read_at(0, &mut got)
        .await
        .unwrap();
    assert_eq!(read, data.len());
    assert_eq!(got, data);
    drop(server);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn hostile_ybegin_metadata_does_not_set_the_volume_length() {
    // POC §6: `=ybegin size`, `name` and `total` lie on every article while
    // `=ypart begin/end` stay truthful. The volume length must come from the
    // extents, never from the header.
    let data = media_bytes(160 * 1024);
    let harness = harness_with(
        FixtureKind::Rar5,
        data.clone(),
        PostOptions {
            article_size: 48 * 1024,
            randomise_ybegin: true,
            ..Default::default()
        },
    )
    .await;
    let release = Engine::with_default_capacity(harness.source.clone())
        .open("hostile", &harness.nzb)
        .await
        .unwrap();
    let member = release.member(0).unwrap();
    assert_eq!(member.size(), data.len() as u64);

    let mut got = vec![0u8; data.len()];
    let read = member.read_at(0, &mut got).await.unwrap();
    assert_eq!(read, data.len());
    assert_eq!(got, data);
}

fn encrypted_rar5_files(data: &[u8], encrypt_headers: bool) -> Vec<(String, Vec<u8>)> {
    nzbvfs_fixture::rar::rar5_encrypted_volumes(
        MEDIA,
        data,
        3,
        &nzbvfs_fixture::rar::Rar5Password {
            password: ENCRYPTED_PASSWORD,
            kdf_count: 4,
            encrypt_headers,
        },
    )
    .into_iter()
    .enumerate()
    .map(|(index, bytes)| (format!("Episode.S01E01.part{}.rar", index + 1), bytes))
    .collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn encrypted_rar5_reads_byte_exact_at_any_offset() {
    // Not a multiple of 16, so the last volume carries padding.
    let data = media_bytes(150 * 1024 + 5);
    for encrypt_headers in [true, false] {
        let tmp = tempfile::tempdir().unwrap();
        let (source, server, mut nzb) =
            post_set(tmp.path(), encrypted_rar5_files(&data, encrypt_headers)).await;
        nzb.password = Some(ENCRYPTED_PASSWORD.into());

        let engine = Engine::with_default_capacity(source.clone());
        let release = engine.open("sealed", &nzb).await.unwrap();
        let layout = release.layout().clone();
        assert_eq!(layout.version, nzbvfs_engine::LAYOUT_VERSION);
        assert!(layout.crypt.is_some());
        let member = release.member(0).unwrap();
        assert_eq!(member.size(), data.len() as u64);
        let chunks = &member.layout().chunks;
        assert_eq!(chunks.len(), 3);
        assert!(chunks.iter().all(|chunk| chunk.iv.is_some()));

        let boundary = chunks[0].len as usize;
        let size = data.len();
        let mut reads = vec![
            (0usize, 1usize),
            (1, 1),
            (15, 1),
            (16, 1),
            (15, 2),
            (4096, 100),
            (size - 1, 1),
            (boundary - 7, 30),
            (boundary + chunks[1].len as usize - 1, 2),
            (size - 40, 40),
            (0, size),
        ];
        reads.push((3, 70_000));
        for (offset, len) in reads {
            let mut got = vec![0u8; len];
            let read = member.read_at(offset as u64, &mut got).await.unwrap();
            assert_eq!(read, len, "read {len} at {offset}");
            assert_eq!(got, &data[offset..offset + len], "bytes {len} at {offset}");
        }

        // The stored layout keeps the KDF inputs and the public check value,
        // never the key itself.
        let json = layout.to_json().unwrap();
        assert!(
            !json.contains("\"key\""),
            "the stored layout must not carry the data key"
        );
        assert!(json.contains("\"salt\""), "the KDF inputs stay");
        assert!(json.contains("\"check\""), "the check value stays");

        // A reopen needs no NNTP and no typed password: unlock derives the key
        // again from the NZB's password.
        let stored = Layout::from_json(&json).unwrap();
        assert!(stored.key().is_none(), "a parsed layout starts locked");
        let reopened = Engine::with_default_capacity(source.clone())
            .reopen("sealed-again", stored, Some(ENCRYPTED_PASSWORD))
            .unwrap();
        let mut got = vec![0u8; 64];
        reopened
            .member(0)
            .unwrap()
            .read_at(boundary as u64 - 32, &mut got)
            .await
            .unwrap();
        assert_eq!(got, &data[boundary - 32..boundary + 32]);
        drop(server);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn encrypted_rar5_needs_the_right_password() {
    let data = media_bytes(40 * 1024);
    let tmp = tempfile::tempdir().unwrap();
    let (source, server, mut nzb) = post_set(tmp.path(), encrypted_rar5_files(&data, true)).await;
    let engine = Engine::with_default_capacity(source);

    let Err(error) = engine.open("none", &nzb).await else {
        panic!("no password must not open");
    };
    assert!(matches!(error, OpenError::Unsupported { .. }), "{error}");
    assert!(error.to_string().contains("no password"), "{error}");

    nzb.password = Some("wrong".into());
    let Err(error) = engine.open("wrong", &nzb).await else {
        panic!("a wrong password must not open");
    };
    assert!(matches!(error, OpenError::InvalidLayout { .. }), "{error}");
    assert!(
        error.to_string().contains("password does not match"),
        "{error}"
    );
    drop(server);
}

#[test]
fn a_stored_layout_unlocks_only_with_the_right_password() {
    let json = r#"{"version":2,"container":"rar5","members":[{"name":"a.mkv","size":4,"chunks":[{"volume":0,"data_start":0,"len":4,"iv":[0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0]}]}],"volumes":[{"name":"a.rar","length":16,"segments":[{"message_id":"<a@b>","number":1,"encoded_bytes":10}]}],"crypt":{"kdf_count":4,"salt":[1,2,3,4,5,6,7,8,9,10,11,12,13,14,15,16],"check":[0,0,0,0,0,0,0,0]}}"#;
    let mut layout = Layout::from_json(json).unwrap();
    assert!(layout.key().is_none(), "a parsed layout starts locked");
    let error = layout.unlock(None).unwrap_err();
    assert!(error.to_string().contains("no password"), "{error}");
    let error = layout.unlock(Some("wrong")).unwrap_err();
    assert!(
        error.to_string().contains("password does not match"),
        "{error}"
    );
    assert!(layout.key().is_none(), "a refused unlock stores no key");

    // A version 2 layout written by an older build carries a `key` field.
    // It still loads, and the stored key is dropped rather than trusted.
    let legacy = json.replace(
        r#""crypt":{"#,
        r#""crypt":{"key":[7,7,7,7,7,7,7,7,7,7,7,7,7,7,7,7,7,7,7,7,7,7,7,7,7,7,7,7,7,7,7,7],"#,
    );
    let parsed = Layout::from_json(&legacy).unwrap();
    assert!(
        parsed.key().is_none(),
        "a stored key is ignored, not trusted"
    );
    assert!(
        !parsed.to_json().unwrap().contains("\"key\""),
        "rewriting a legacy layout drops the key"
    );
}

#[test]
fn a_version_1_layout_still_loads_without_a_key() {
    let v1 = r#"{"version":1,"container":"rar5","members":[{"name":"a.mkv","size":4,"chunks":[{"volume":0,"data_start":0,"len":4}]}],"volumes":[{"name":"a.rar","length":4,"segments":[{"message_id":"<a@b>","number":1,"encoded_bytes":10}]}]}"#;
    let layout = Layout::from_json(v1).unwrap();
    assert_eq!(layout.version, 1);
    assert!(layout.crypt.is_none());
    assert_eq!(layout.members[0].chunks[0].iv, None);

    let keyed = v1.replace(
        r#""chunks":[{"volume":0,"data_start":0,"len":4}]"#,
        r#""chunks":[{"volume":0,"data_start":0,"len":4,"iv":[0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0]}]"#,
    );
    let error = Layout::from_json(&keyed).unwrap_err();
    assert!(error.to_string().contains("no key"), "{error}");
}

/// Post `volumes` as `*.partN.rar` and try to open the release.
async fn open_posted_volumes(
    volumes: &[Vec<u8>],
) -> (
    Result<Arc<nzbvfs_engine::Release<AtlasArticleSource>>, OpenError>,
    MockNntpServer,
) {
    let tmp = tempfile::tempdir().unwrap();
    let store = ArticleStore::new();
    let mut files = Vec::new();
    for (index, bytes) in volumes.iter().enumerate() {
        let name = format!("Episode.S01E01.part{}.rar", index + 1);
        let posted = yenc::post_file(&name, bytes, &PostOptions::default(), &mut |article| {
            store.insert(article)
        });
        files.push(NzbFile::from_posted(POSTER, DATE, &posted));
    }
    let nzb_path = tmp.path().join("padded.nzb");
    nzb::write(&nzb_path, &files).unwrap();
    let nzb = Nzb::open(&nzb_path).unwrap();
    let server = MockNntpServer::start(store, MockServerConfig::default())
        .await
        .unwrap();
    let source = Arc::new(AtlasArticleSource::with_config(
        &[server_config(server.port())],
        SourceConfig::default(),
    ));
    let opened = Engine::with_default_capacity(source)
        .open("padded", &nzb)
        .await;
    (opened, server)
}

fn assert_size_mismatch(
    result: Result<Arc<nzbvfs_engine::Release<AtlasArticleSource>>, OpenError>,
) {
    match result {
        Err(OpenError::SizeMismatch { .. }) => {}
        Err(other) => panic!("expected SizeMismatch, got {other}"),
        Ok(_) => panic!("a volume with unexplained trailing bytes must not open"),
    }
}

/// WI-4440: release tools zero-pad each volume to a round size after the
/// end-of-archive block (live: 99,999,982 -> 100,000,000, +18; and
/// 104,857,593 -> 104,857,600, +7). The padding is read and accepted, and the
/// member's offsets and bytes do not change.
async fn assert_zero_padded_volumes_open(kind: FixtureKind, gap: usize) {
    let data = media_bytes(120 * 1024);
    let plain = match kind {
        FixtureKind::Rar5 => nzbvfs_fixture::rar::rar5_volumes(MEDIA, &data, 3),
        FixtureKind::Rar4 => nzbvfs_fixture::rar::rar4_volumes(MEDIA, &data, 3),
        _ => unreachable!("only RAR fixtures are padded"),
    };
    let reference = {
        let (opened, _server) = open_posted_volumes(&plain).await;
        opened.unwrap().member(0).unwrap().layout().chunks.clone()
    };

    // Pad every volume to the same round size: `gap` bytes past the longest.
    let size = plain.iter().map(Vec::len).max().unwrap() + gap;
    let mut padded = plain.clone();
    nzbvfs_fixture::rar::zero_pad_volumes(&mut padded, size);

    let (opened, _server) = open_posted_volumes(&padded).await;
    let release = opened.unwrap_or_else(|error| panic!("{kind:?} +{gap}: {error}"));
    let member = release.member(0).unwrap();
    assert_eq!(member.size(), data.len() as u64);
    let chunks = &member.layout().chunks;
    assert_eq!(chunks.len(), reference.len());
    for (padded, plain) in chunks.iter().zip(&reference) {
        assert_eq!(padded.data_start, plain.data_start, "offsets are unchanged");
        assert_eq!(padded.len, plain.len, "lengths are unchanged");
    }
    release.layout().validate().unwrap();
    let mut whole = vec![0u8; data.len()];
    member.read_at(0, &mut whole).await.unwrap();
    assert_eq!(whole, data, "{kind:?} +{gap} member is byte-exact");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn wi4440_zero_padded_rar_volumes_open_with_exact_member_offsets() {
    assert_zero_padded_volumes_open(FixtureKind::Rar5, 18).await;
    assert_zero_padded_volumes_open(FixtureKind::Rar5, 7).await;
    assert_zero_padded_volumes_open(FixtureKind::Rar4, 18).await;
    assert_zero_padded_volumes_open(FixtureKind::Rar4, 7).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn wi4440_unexplained_trailing_bytes_still_fail_the_invariant() {
    let data = media_bytes(120 * 1024);
    let base = nzbvfs_fixture::rar::rar5_volumes(MEDIA, &data, 3);

    // A non-zero byte in the padding.
    let mut dirty = base.clone();
    dirty[0].extend_from_slice(&[0, 0, 0, 1, 0, 0, 0]);
    let (opened, _server) = open_posted_volumes(&dirty).await;
    assert_size_mismatch(opened);

    // Padding above the cap, even though every byte is zero.
    let mut huge = base.clone();
    let len = huge[0].len() + 64 * 1024 + 1;
    huge[0].resize(len, 0);
    let (opened, _server) = open_posted_volumes(&huge).await;
    assert_size_mismatch(opened);

    // Exactly the cap is accepted (the bound is inclusive).
    let mut at_cap = base.clone();
    let len = at_cap[0].len() + 64 * 1024;
    at_cap[0].resize(len, 0);
    let (opened, _server) = open_posted_volumes(&at_cap).await;
    opened.expect("padding at the cap opens");

    // A volume truncated by one byte: the end block is cut short.
    let mut cut = base.clone();
    cut[0].pop();
    let (opened, _server) = open_posted_volumes(&cut).await;
    assert!(opened.is_err(), "a volume short by one byte must not open");
}

// ---------------------------------------------------------------- WI-4499
// A reported member size is the exact decoded length. Reading a member to EOF
// must return exactly `size()` bytes, whatever the container.

/// Read `member` front to back with an awkward buffer size until EOF.
async fn read_to_eof<S: nzbvfs_engine::ByteSource>(member: &nzbvfs_engine::Member<S>) -> Vec<u8> {
    let mut out = Vec::new();
    let mut buf = vec![0u8; 7001];
    loop {
        let read = member.read_at(out.len() as u64, &mut buf).await.unwrap();
        if read == 0 {
            break;
        }
        out.extend_from_slice(&buf[..read]);
    }
    out
}

fn assert_exact<S: nzbvfs_engine::ByteSource>(
    member: &nzbvfs_engine::Member<S>,
    got: &[u8],
    want: &[u8],
    what: &str,
) {
    assert_eq!(
        got.len() as u64,
        member.size(),
        "{what}: bytes read until EOF equal the reported size"
    );
    assert_eq!(member.size(), want.len() as u64, "{what}: size is decoded");
    assert_eq!(got, want, "{what}: bytes match");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn wi4499_every_container_reads_to_eof_at_its_reported_size() {
    for kind in FixtureKind::ALL {
        // An odd length, so no part boundary lands on a round number.
        let data = media_bytes(200 * 1024 + 37);
        let harness = harness(kind, data.clone()).await;
        let release = Engine::with_default_capacity(harness.source.clone())
            .open(kind.as_str(), &harness.nzb)
            .await
            .unwrap();
        let member = release.member(0).unwrap();
        let got = read_to_eof(member).await;
        assert_exact(member, &got, &data, &format!("{kind:?}"));
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn wi4499_multipart_and_obfuscated_rar_read_to_eof_at_their_size() {
    for volumes in [2usize, 3, 5, 8] {
        let data = media_bytes(300 * 1024 + 11);
        let rar4 = nzbvfs_fixture::rar::rar4_volumes(MEDIA, &data, volumes);
        let rar5 = nzbvfs_fixture::rar::rar5_volumes(MEDIA, &data, volumes);
        for (label, set) in [("rar4", rar4), ("rar5", rar5)] {
            for obfuscated in [false, true] {
                let tmp = tempfile::tempdir().unwrap();
                let files = set
                    .iter()
                    .cloned()
                    .enumerate()
                    .map(|(index, bytes)| {
                        let name = if obfuscated {
                            // A random stem and no part number; NZB order
                            // decides the volume order.
                            format!(
                                "{:032x}.rar",
                                0xA5A5_u128 * (index as u128 + 1) * 0x9E37_79B9
                            )
                        } else {
                            format!("Episode.S01E01.part{}.rar", index + 1)
                        };
                        (name, bytes)
                    })
                    .collect();
                let (source, server, nzb) = post_set(tmp.path(), files).await;
                let release = Engine::with_default_capacity(source)
                    .open("wi4499", &nzb)
                    .await
                    .unwrap();
                let member = release.member(0).unwrap();
                let got = read_to_eof(member).await;
                assert_exact(
                    member,
                    &got,
                    &data,
                    &format!("{label} x{volumes} obfuscated={obfuscated}"),
                );
                drop(server);
            }
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn wi4499_season_pack_members_each_read_to_eof_at_their_size() {
    // Each episode is its own release in one engine, as the catalogue holds a
    // season pack: every member's size is its own decoded length.
    for kind in [FixtureKind::Plain, FixtureKind::Rar5, FixtureKind::Rar4] {
        for episode in 0..4usize {
            let data = media_bytes(90 * 1024 + episode * 4099 + 3);
            let harness = harness(kind, data.clone()).await;
            let engine = Engine::with_default_capacity(harness.source.clone());
            let release = engine
                .open(&format!("{}-e{episode}", kind.as_str()), &harness.nzb)
                .await
                .unwrap();
            let member = release.member(0).unwrap();
            let got = read_to_eof(member).await;
            assert_exact(member, &got, &data, &format!("{kind:?} episode {episode}"));
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn wi4499_unknown_header_size_never_guesses_uneven_middle_volumes() {
    // The RAR5 headers declare no whole-member size, and the middle volumes
    // differ in length. Assuming "middle looks like volume 2" would report a
    // size that is wrong by the difference; the open must walk every head.
    let tmp = tempfile::tempdir().unwrap();
    let data = media_bytes(300 * 1024 + 5);
    let parts = [90_000usize, 60_000, 40_000, 75_000, data.len() - 265_000];
    let volumes = nzbvfs_fixture::rar::rar5_volumes_unknown_size_parts(MEDIA, &data, &parts);
    let files = volumes
        .into_iter()
        .enumerate()
        .map(|(index, bytes)| (format!("Episode.S01E01.part{}.rar", index + 1), bytes))
        .collect();
    let (source, server, nzb) = post_set(tmp.path(), files).await;

    let release = Engine::with_default_capacity(source)
        .open("unknown-size", &nzb)
        .await
        .unwrap();
    let member = release.member(0).unwrap();
    let lens: Vec<u64> = member.layout().chunks.iter().map(|c| c.len).collect();
    assert_eq!(lens, parts.map(|part| part as u64));
    let got = read_to_eof(member).await;
    assert_exact(member, &got, &data, "unknown-size uneven RAR5");
    drop(server);
}

const NFO: &str = "Episode.S01E01-GRP.nfo";

fn nfo_bytes() -> Vec<u8> {
    b"release notes: stored first, before the video\r\n".repeat(20)
}

fn volume_files(volumes: Vec<Vec<u8>>) -> Vec<(String, Vec<u8>)> {
    volumes
        .into_iter()
        .enumerate()
        .map(|(index, bytes)| (format!("Episode.S01E01.part{}.rar", index + 1), bytes))
        .collect()
}

async fn assert_opens_with_leading_nfo(rar5: bool, volume_count: usize) {
    let tmp = tempfile::tempdir().unwrap();
    let data = media_bytes(300 * 1024);
    let mut volumes = if rar5 {
        nzbvfs_fixture::rar::rar5_volumes(MEDIA, &data, volume_count)
    } else {
        nzbvfs_fixture::rar::rar4_volumes(MEDIA, &data, volume_count)
    };
    if rar5 {
        nzbvfs_fixture::rar::rar5_add_leading_member(&mut volumes, NFO, &nfo_bytes());
    } else {
        nzbvfs_fixture::rar::rar4_add_leading_member(&mut volumes, NFO, &nfo_bytes());
    }
    let (source, server, nzb) = post_set(tmp.path(), volume_files(volumes)).await;

    let release = Engine::with_default_capacity(source)
        .open("nfo-first", &nzb)
        .await
        .expect("a small leading member must not invalidate the set");
    let layout = release.layout();
    assert_eq!(layout.members.len(), 1);
    assert_eq!(layout.members[0].name, MEDIA);
    assert_eq!(layout.members[0].size, data.len() as u64);
    assert_eq!(layout.members[0].chunks.len(), volume_count);

    let mut got = vec![0u8; data.len()];
    let read = release
        .member(0)
        .unwrap()
        .read_at(0, &mut got)
        .await
        .unwrap();
    assert_eq!(read, data.len());
    assert_eq!(got, data);
    drop(server);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn rar5_set_with_a_leading_nfo_maps_the_video_exactly() {
    assert_opens_with_leading_nfo(true, 3).await;
    assert_opens_with_leading_nfo(true, 5).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn rar4_set_with_a_leading_nfo_maps_the_video_exactly() {
    assert_opens_with_leading_nfo(false, 3).await;
    assert_opens_with_leading_nfo(false, 5).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_continuation_volume_of_another_member_is_still_refused() {
    for rar5 in [true, false] {
        let tmp = tempfile::tempdir().unwrap();
        let data = media_bytes(300 * 1024);
        let build = |name: &str| {
            if rar5 {
                nzbvfs_fixture::rar::rar5_volumes(name, &data, 3)
            } else {
                nzbvfs_fixture::rar::rar4_volumes(name, &data, 3)
            }
        };
        let mut volumes = build(MEDIA);
        let other = build("Other.Release.mkv");
        // Volume 1 carries a different member that is not a leading file.
        volumes[1] = other[1].clone();
        let (source, server, nzb) = post_set(tmp.path(), volume_files(volumes)).await;
        let error = Engine::with_default_capacity(source)
            .open("disagree", &nzb)
            .await
            .err()
            .expect("volumes of different members must not open");
        assert!(
            matches!(error, OpenError::InvalidLayout { ref detail } if detail.contains("but volume 0 names")),
            "expected InvalidLayout, got {error}"
        );
        drop(server);
    }
}

/// WI-5818: a RAR5 set whose first volume declares a provisional member size.
/// In the live sets (three Bourne releases) volume 0's size is 4096-aligned and
/// about 0.876 of the real one; the last volume's is exact, and the volumes'
/// data areas add up to it. `declared` holds every volume's declared size.
async fn assert_opens_at_the_last_volumes_size(declared: Vec<Option<u64>>, data: &[u8]) {
    let tmp = tempfile::tempdir().unwrap();
    let count = declared.len();
    let volumes = nzbvfs_fixture::rar::rar5_volumes_declaring(MEDIA, data, &declared);
    let (source, server, nzb) = post_set(tmp.path(), volume_files(volumes)).await;

    let release = Engine::with_default_capacity(source)
        .open("provisional-size", &nzb)
        .await
        .expect("a provisional first-volume size must not refuse the set");
    let member = release.member(0).unwrap();
    assert_eq!(member.layout().chunks.len(), count);
    let got = read_to_eof(member).await;
    assert_exact(member, &got, data, &format!("{declared:?}"));
    drop(server);
}

fn provisional(len: usize) -> u64 {
    (len as u64 * 876 / 1000) / 4096 * 4096
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn wi5818_rar5_first_volume_provisional_size_opens_at_the_exact_size() {
    let data = media_bytes(300 * 1024 + 831);
    let real = Some(data.len() as u64);
    let early = Some(provisional(data.len()));
    // Two volumes, three (fast-path probe set) and five (unprobed middles,
    // which repeat the provisional size).
    assert_opens_at_the_last_volumes_size(vec![early, real], &data).await;
    assert_opens_at_the_last_volumes_size(vec![early, early, real], &data).await;
    assert_opens_at_the_last_volumes_size(vec![early, early, early, early, real], &data).await;
    // Volume 0 flags the size unknown and only the last volume knows it.
    assert_opens_at_the_last_volumes_size(vec![None, None, real], &data).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn wi5818_a_last_volume_size_the_data_does_not_bear_out_is_still_refused() {
    let data = media_bytes(300 * 1024 + 831);
    let real = data.len() as u64;
    for declared in [
        // Volume 0 is right and the last volume is not.
        vec![Some(real), Some(real), Some(real + 4096)],
        vec![Some(real), Some(real), Some(real - 1000)],
        // Both disagree with the data.
        vec![Some(provisional(data.len())), Some(real), Some(real + 1)],
    ] {
        let tmp = tempfile::tempdir().unwrap();
        let volumes = nzbvfs_fixture::rar::rar5_volumes_declaring(MEDIA, &data, &declared);
        let (source, server, nzb) = post_set(tmp.path(), volume_files(volumes)).await;
        let result = Engine::with_default_capacity(source)
            .open("disagree", &nzb)
            .await;
        match result {
            Err(OpenError::SizeMismatch { .. } | OpenError::InvalidLayout { .. }) => {}
            Err(other) => panic!("{declared:?}: expected a size refusal, got {other}"),
            Ok(_) => panic!("{declared:?}: sizes the data does not bear out must not open"),
        }
        drop(server);
    }
}
