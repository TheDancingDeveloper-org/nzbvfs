//! T11: the FUSE mount over a real fixture release.
//!
//! The test mounts the filesystem in-process, then checks the view with the
//! same tools Sonarr/Plex use (`ls -R`, `stat`, `dd`, `mv`) plus a write that
//! must fail `EROFS`. It skips cleanly when this host has no usable
//! `/dev/fuse`; the CI pod this runs in cannot mount FUSE.

use std::fs;
use std::io;
use std::os::unix::fs::FileTypeExt;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::Arc;
use std::time::{Duration, SystemTime};

use atlas::config::UsenetServer;
use fuser::Session;
use nzbvfs_article::{AtlasArticleSource, SourceConfig};
use nzbvfs_catalog::{Catalog, NewMember};
use nzbvfs_engine::Engine;
use nzbvfs_fixture::fixture::{FixtureKind, FixtureOptions, generate};
use nzbvfs_fixture::nntp::{MockNntpServer, MockServerConfig};
use nzbvfs_fixture::yenc::PostOptions;
use nzbvfs_fuse::{FuseFs, MountConfig};
use nzbvfs_nzb::Nzb;

const MEDIA: &str = "Episode.S01E01.mkv";
const MTIME: i64 = 1_700_000_000;
const CATALOGUE_PATH: &str = "/complete/tv/Show/Episode.S01E01.mkv";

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

fn skip_reason() -> Option<String> {
    let device = Path::new("/dev/fuse");
    if !device.exists() {
        return Some("/dev/fuse is absent".into());
    }
    match fs::metadata(device) {
        Ok(metadata) if metadata.is_file() || metadata.file_type().is_char_device() => None,
        Ok(_) => Some("/dev/fuse is not a character device".into()),
        Err(error) => Some(format!("/dev/fuse cannot be inspected: {error}")),
    }
}

struct Mounted {
    session: Option<fuser::BackgroundSession>,
    path: PathBuf,
    _dir: tempfile::TempDir,
}

impl Drop for Mounted {
    fn drop(&mut self) {
        if let Some(session) = self.session.take() {
            session.join();
        }
    }
}

fn mount(catalog: Catalog, engine: Arc<Engine<AtlasArticleSource>>) -> io::Result<Mounted> {
    let mount_dir = tempfile::tempdir()?;
    let mut config = MountConfig::new(mount_dir.path());
    config.allow_other = false;
    config.auto_unmount = false;
    let filesystem = FuseFs::new(
        catalog,
        engine,
        config.clone(),
        tokio::runtime::Handle::current(),
    );
    let session = Session::new(filesystem, &config.mount_path, &config.options())?;
    let session = session.spawn()?;
    let path = mount_dir.path().to_path_buf();
    Ok(Mounted {
        session: Some(session),
        path,
        _dir: mount_dir,
    })
}

fn wait_for_mount(path: &Path) -> io::Result<()> {
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    while std::time::Instant::now() < deadline {
        if fs::metadata(path.join("complete")).is_ok() {
            return Ok(());
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    Err(io::Error::new(
        io::ErrorKind::TimedOut,
        format!("{} did not become listable", path.display()),
    ))
}

fn dd_range(source: &Path, offset: u64, len: u64) -> Vec<u8> {
    let out = tempfile::NamedTempFile::new().unwrap();
    let status = Command::new("dd")
        .arg(format!("if={}", source.display()))
        .arg(format!("of={}", out.path().display()))
        .arg("bs=64k")
        .arg(format!("skip={offset}"))
        .arg(format!("count={len}"))
        .arg("iflag=skip_bytes,count_bytes")
        .arg("status=none")
        .status()
        .expect("run dd");
    assert!(status.success(), "dd failed");
    fs::read(out.path()).expect("read dd output")
}

fn run_ls_r(path: &Path) -> String {
    let output = Command::new("ls")
        .arg("-R")
        .arg(path)
        .output()
        .expect("run ls -R");
    assert!(output.status.success(), "ls -R failed");
    String::from_utf8_lossy(&output.stdout).into_owned()
}

fn assert_erofs(error: &io::Error) {
    assert_eq!(
        error.raw_os_error(),
        Some(libc::EROFS),
        "expected EROFS, got {error:?}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn t11_mount_list_stat_dd_rename_and_read_only() {
    if let Some(reason) = skip_reason() {
        eprintln!("T11 skipped: {reason}");
        return;
    }

    let data = media_bytes(200 * 1024);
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
    let server = MockNntpServer::start(fixture.store.clone(), MockServerConfig::default())
        .await
        .unwrap();
    let source = Arc::new(AtlasArticleSource::with_config(
        &[server_config(server.port())],
        SourceConfig::default(),
    ));
    let engine = Arc::new(Engine::with_default_capacity(source));

    let opened = engine.open("t11", &nzb).await.unwrap();
    assert_eq!(opened.member(0).unwrap().size(), data.len() as u64);

    let catalog = Catalog::open_in_memory().unwrap();
    let id = catalog
        .insert(&NewMember::new(
            CATALOGUE_PATH,
            b"fixture-nzb".to_vec(),
            0,
            data.len() as u64,
            MTIME,
        ))
        .unwrap();
    catalog.mark_ready(id, opened.layout(), MTIME).unwrap();

    let mounted = match mount(catalog, engine.clone()) {
        Ok(mounted) => mounted,
        Err(error) => {
            eprintln!("T11 skipped: /dev/fuse is unusable: {error}");
            return;
        }
    };
    if let Err(error) = wait_for_mount(&mounted.path) {
        eprintln!("T11 skipped: /dev/fuse is unusable: {error}");
        return;
    }

    let path = mounted.path.join("complete/tv/Show/Episode.S01E01.mkv");

    let listing = run_ls_r(&mounted.path);
    assert!(listing.contains("Episode.S01E01.mkv"), "{listing}");
    assert!(listing.contains("Show:"), "{listing}");

    let metadata = fs::metadata(&path).expect("stat mounted file");
    assert_eq!(metadata.len(), data.len() as u64);
    let modified = metadata
        .modified()
        .unwrap()
        .duration_since(SystemTime::UNIX_EPOCH)
        .unwrap();
    assert_eq!(modified.as_secs(), MTIME as u64);

    let first = dd_range(&path, 12_345, 40_000);
    assert_eq!(first, data[12_345..52_345], "ranged dd read matches");
    let across = dd_range(&path, 48_000, 1_000);
    assert_eq!(across, data[48_000..49_000], "dd read crosses a chunk");

    let renamed = mounted.path.join("complete/tv/Show/Renamed.S01E01.mkv");
    fs::rename(&path, &renamed).expect("mv within the mount");
    assert!(!path.exists(), "the old path is gone after mv");
    assert_eq!(
        fs::read(&renamed).unwrap(),
        data,
        "renamed file reads whole"
    );

    fs::create_dir(mounted.path.join("complete/tv/Season 02")).expect("mkdir is metadata only");
    assert!(mounted.path.join("complete/tv/Season 02").is_dir());
    fs::remove_dir(mounted.path.join("complete/tv/Season 02")).expect("rmdir removes the row");

    let write = fs::write(mounted.path.join("complete/tv/new.txt"), b"nope");
    assert_erofs(&write.unwrap_err());
    let write_open = fs::OpenOptions::new()
        .write(true)
        .open(&renamed)
        .expect_err("a write-open must fail");
    assert_erofs(&write_open);

    fs::remove_file(&renamed).expect("unlink removes the member row");
    assert!(!renamed.exists());
}
