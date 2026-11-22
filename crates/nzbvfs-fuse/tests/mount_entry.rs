//! WI-4488 review blocker 1: `mount()` must serve FUSE_INIT before anything
//! touches the mount root. The old code canonicalized the root after
//! `Session::new` and before the loop ran, which hangs. This goes through
//! `mount()` itself. Skips only when `/dev/fuse` is absent.

use std::path::Path;
use std::process::Command;
use std::sync::Arc;
use std::time::{Duration, Instant};

use nzbvfs_article::{AtlasArticleSource, SourceConfig};
use nzbvfs_catalog::Catalog;
use nzbvfs_engine::Engine;
use nzbvfs_fuse::{MountConfig, mount};

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn mount_serves_init_and_does_not_hang() {
    if !Path::new("/dev/fuse").exists() {
        eprintln!("mount_entry skipped: /dev/fuse is absent");
        return;
    }
    let catalog = Catalog::open_in_memory().unwrap();
    catalog.mkdir("/complete", 1_700_000_000).unwrap();
    let source = Arc::new(AtlasArticleSource::with_config(
        &[],
        SourceConfig::default(),
    ));
    let engine = Arc::new(Engine::with_default_capacity(source));

    let dir = tempfile::tempdir().unwrap();
    let mut config = MountConfig::new(dir.path());
    config.allow_other = false;
    config.auto_unmount = false;
    let root = dir.path().to_path_buf();

    let task = tokio::spawn(mount(
        catalog,
        engine,
        config,
        tokio::runtime::Handle::current(),
    ));

    // The mount must become listable: a hung startup never answers.
    let probe_root = root.clone();
    let listable = tokio::task::spawn_blocking(move || {
        let deadline = Instant::now() + Duration::from_secs(15);
        while Instant::now() < deadline {
            if std::fs::metadata(probe_root.join("complete")).is_ok() {
                return true;
            }
            std::thread::sleep(Duration::from_millis(50));
        }
        false
    })
    .await
    .unwrap();

    // End the session whatever happened, so the test never leaks a mount.
    let _ = Command::new("fusermount3")
        .arg("-u")
        .arg("-z")
        .arg(&root)
        .status();
    let finished = tokio::time::timeout(Duration::from_secs(15), task).await;

    assert!(listable, "mount() never served requests (startup hang)");
    let result = finished
        .expect("mount() did not return after unmount")
        .unwrap();
    assert!(result.is_ok(), "mount() failed: {result:?}");
}
