//! WI-4488: a release added to the catalogue appears within the directory TTL,
//! and parallel metadata calls on a multi-threaded mount all succeed.
//!
//! Skips only when this host has no `/dev/fuse`.

use std::fs;
use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, Instant};

use fuser::Session;
use nzbvfs_article::{AtlasArticleSource, SourceConfig};
use nzbvfs_catalog::Catalog;
use nzbvfs_engine::Engine;
use nzbvfs_fuse::{FuseFs, MountConfig};

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn new_entries_appear_within_the_ttl_and_parallel_stats_succeed() {
    if !Path::new("/dev/fuse").exists() {
        eprintln!("ttl_and_threads skipped: /dev/fuse is absent");
        return;
    }

    let catalog = Catalog::open_in_memory().unwrap();
    catalog.mkdir("/complete", 1_700_000_000).unwrap();
    let source = Arc::new(AtlasArticleSource::with_config(
        &[],
        SourceConfig::default(),
    ));
    let engine = Arc::new(Engine::with_default_capacity(source));

    let mount_dir = tempfile::tempdir().unwrap();
    let mut config = MountConfig::new(mount_dir.path());
    config.allow_other = false;
    config.auto_unmount = false;
    config.threads = 4;
    config.dir_ttl = Duration::from_millis(300);
    config.attr_ttl = Duration::from_secs(300);
    let dir_ttl = config.dir_ttl;
    let filesystem = FuseFs::new(
        catalog.clone(),
        engine,
        config.clone(),
        tokio::runtime::Handle::current(),
    );
    let session = Session::new(filesystem, &config.mount_path, &config.options())
        .expect("mount")
        .spawn()
        .expect("spawn the session");
    let root = mount_dir.path().to_path_buf();

    let deadline = Instant::now() + Duration::from_secs(10);
    while fs::metadata(root.join("complete")).is_err() {
        assert!(Instant::now() < deadline, "mount never became listable");
        std::thread::sleep(Duration::from_millis(50));
    }

    // Prime the kernel's cache for the directory, then add a sibling behind
    // the mount's back (the way an intake lands a release).
    assert!(
        fs::read_dir(root.join("complete"))
            .unwrap()
            .next()
            .is_none()
    );
    catalog
        .mkdir("/complete/Release.2026", 1_700_000_100)
        .unwrap();
    let added = Instant::now();
    let seen = loop {
        let names: Vec<_> = fs::read_dir(root.join("complete"))
            .unwrap()
            .map(|entry| entry.unwrap().file_name())
            .collect();
        if names.iter().any(|name| name == "Release.2026") {
            break added.elapsed();
        }
        assert!(
            added.elapsed() < dir_ttl + Duration::from_secs(2),
            "the new release was not visible within the TTL"
        );
        std::thread::sleep(Duration::from_millis(25));
    };
    eprintln!("new release visible after {seen:?} (dir_ttl {dir_ttl:?})");
    assert!(fs::metadata(root.join("complete/Release.2026")).is_ok());

    // Parallel stats of one path and of missing paths all get answered.
    let handles: Vec<_> = (0..16)
        .map(|index| {
            let root = root.clone();
            std::thread::spawn(move || {
                assert!(fs::metadata(root.join("complete/Release.2026")).is_ok());
                assert!(fs::metadata(root.join(format!("complete/absent-{index}"))).is_err());
            })
        })
        .collect();
    for handle in handles {
        handle.join().expect("a parallel stat failed");
    }

    session.join();
}
