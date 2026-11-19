//! T11: the FUSE mount over a real fixture release.
//!
//! The test mounts the filesystem in-process, then checks the view with the
//! same tools Sonarr/Plex use (`ls -R`, `stat`, `dd`, `mv`) plus a write that
//! must fail `EROFS`. It skips only when this host has no `/dev/fuse`; a mount
//! failure on a host that has the device is a test failure.

use std::fs;
use std::io;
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

/// `statvfs` of `path`, as `(blocks, bavail, frsize)`.
fn statvfs_of(path: &Path) -> (u64, u64, u64) {
    use std::os::unix::ffi::OsStrExt;

    let c_path = std::ffi::CString::new(path.as_os_str().as_bytes()).unwrap();
    let mut buf: libc::statvfs = unsafe { std::mem::zeroed() };
    let rc = unsafe { libc::statvfs(c_path.as_ptr(), &mut buf) };
    assert_eq!(rc, 0, "statvfs {}", path.display());
    (
        buf.f_blocks as u64,
        buf.f_bavail as u64,
        buf.f_frsize as u64,
    )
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
    if !Path::new("/dev/fuse").exists() {
        eprintln!("T11 skipped: /dev/fuse is absent");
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

    let mounted = mount(catalog, engine.clone()).expect("mount the nzbvfs filesystem");
    wait_for_mount(&mounted.path).expect("mount point did not become listable");

    // A zeroed `statfs` makes Sonarr reject every release as "Importing after
    // download will exceed available disk space", so the mount must report the
    // backing store it was configured with.
    let (blocks, bavail, frsize) = statvfs_of(&mounted.path);
    assert!(blocks > 0, "statfs reports no total blocks");
    assert!(bavail > 0, "statfs reports no available blocks");
    assert_eq!(frsize, 4096, "statfs block size");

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

    // The *arr root-folder probe: one allowlisted name may be written, read
    // back and unlinked. Nothing about it reaches the store.
    let probe = mounted.path.join("complete/tv/sonarr_write_test.txt");
    fs::write(&probe, b"sonarr probe").expect("an arr write probe is accepted");
    assert_eq!(fs::read(&probe).unwrap(), b"sonarr probe");
    assert_eq!(fs::metadata(&probe).unwrap().len(), 12);
    fs::remove_file(&probe).expect("the probe unlinks");
    assert!(!probe.exists());
    assert_erofs(&fs::write(mounted.path.join("complete/tv/other.txt"), b"nope").unwrap_err());
}
