//! ED-2 done-when 3 (WI-5513): a read that fails for good on a ready path
//! posts `/ready/feedback` once per slot and binding rev, with the missing
//! articles (`health` on the wire) or `size_mismatch` reason.

mod common;

use std::sync::Arc;
use std::time::{Duration, Instant};

use common::*;
use nzbvfs_catalog::{Catalog, ReadyBinding};
use nzbvfs_http::{CatalogLibrary, Library, ReadyFailureReason, ReadyReadFailure};
use nzbvfs_ready::{Feedback, ReadFeedback, ReadyApi, ReadySync, SyncConfig};

fn config() -> SyncConfig {
    SyncConfig {
        retry_after: Duration::ZERO,
        ..SyncConfig::default()
    }
}

/// Wait for the feedback thread to have posted `n` reports.
async fn feedback_after(vault: &Vault, n: usize) -> Vec<Feedback> {
    let start = Instant::now();
    loop {
        let got = vault.feedback.lock().unwrap().clone();
        if got.len() >= n || start.elapsed() > Duration::from_secs(10) {
            return got;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

/// Read the whole path, returning whether some read failed.
async fn read_fails(lib: &dyn Library, path: &str) -> bool {
    let Ok(Some(reader)) = lib.open(path).await else {
        return true;
    };
    let mut buf = vec![0u8; 16 * 1024];
    let mut at = 0u64;
    loop {
        match reader.read_at(at, &mut buf).await {
            Ok(0) => return false,
            Ok(n) => at += n as u64,
            Err(_) => return true,
        }
    }
}

const PATH: &str = "/ready/Movies/Heat (1995)/Heat (1995).mkv";

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_broken_ready_read_is_reported_once_per_slot_and_rev() {
    let nntp = Nntp::start().await;
    let vault = Vault::new();
    let data = media_bytes(120 * 1024, 31);
    let (nzb, posted) = post(&nntp.store, &[("Heat.mkv".into(), data.clone())]);
    let sha = vault.add_nzb(nzb);
    vault.bind(movie("m1", "Heat", 1995, &sha, "Heat.mkv", data.len()));

    let engine = nntp.engine();
    let catalog = Catalog::open_in_memory().unwrap();
    let api: Arc<dyn ReadyApi> = vault.clone();
    let sync = ReadySync::new(catalog.clone(), engine.clone(), api.clone(), config());
    assert_eq!(sync.sync_once().await.unwrap().bound, 1);
    let lib = CatalogLibrary::new(
        catalog.clone(),
        engine.clone(),
        tokio::runtime::Handle::current(),
    )
    .with_ready_grace(Duration::ZERO)
    .with_ready_failures(Arc::new(ReadFeedback::new(api)));

    // Healthy: reads fine, nothing reported.
    assert!(!read_fails(&lib, PATH).await);

    // The articles expire after the bind: every read of the tail fails.
    for article in &posted[0].articles[4..] {
        nntp.store.remove(&article.message_id).unwrap();
    }
    for _ in 0..5 {
        assert!(read_fails(&lib, PATH).await, "the read must fail");
    }
    let feedback = feedback_after(&vault, 1).await;
    tokio::time::sleep(Duration::from_millis(200)).await;
    let feedback_now = vault.feedback.lock().unwrap().clone();
    assert_eq!(
        feedback_now.len(),
        1,
        "once per slot and rev: {feedback_now:?}"
    );
    assert_eq!(feedback[0].release_id, "rel-m1");
    assert_eq!(feedback[0].nzb_sha256, sha);
    assert_eq!(feedback[0].reason, "health", "missing articles");
    assert_eq!(feedback[0].planner, "nzbvfs");
    assert_eq!(
        (feedback[0].advertised_size, feedback[0].actual_size),
        (0, 0)
    );

    // A rebind (new rev) of the slot is a new key: reported again, once.
    vault.bind(movie("m1", "Heat", 1995, &sha, "Heat.mkv", data.len()));
    let report = sync.sync_once().await.unwrap();
    assert_eq!(report.bound, 1, "{report:?}");
    for _ in 0..3 {
        assert!(read_fails(&lib, PATH).await);
    }
    let feedback = feedback_after(&vault, 2).await;
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert_eq!(vault.feedback.lock().unwrap().len(), 2, "{feedback:?}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_size_mismatch_at_open_is_reported_with_both_sizes() {
    let nntp = Nntp::start().await;
    let vault = Vault::new();
    let data = media_bytes(40 * 1024 + 3, 32);
    let (nzb, _) = post(&nntp.store, &[("Heat.mkv".into(), data.clone())]);
    let sha = vault.add_nzb(nzb);
    let item = vault.bind(movie("m1", "Heat", 1995, &sha, "Heat.mkv", data.len()));

    let engine = nntp.engine();
    let tmp = tempfile::tempdir().unwrap();
    let db = tmp.path().join("c.sqlite");
    let catalog = Catalog::open(&db).unwrap();
    let api: Arc<dyn ReadyApi> = vault.clone();
    ReadySync::new(catalog.clone(), engine.clone(), api.clone(), config())
        .sync_once()
        .await
        .unwrap();
    // A binding whose size disagrees with its stored layout. The catalogue
    // refuses to write one, so damage the row as a bad migration would.
    let changed = rusqlite::Connection::open(&db)
        .unwrap()
        .execute(
            "UPDATE ready_slots SET size = size + 1000, binding_rev = ?1 WHERE slot = 'm1'",
            [item.binding_rev + 1],
        )
        .unwrap();
    assert_eq!(changed, 1);

    let lib = CatalogLibrary::new(
        catalog.clone(),
        engine.clone(),
        tokio::runtime::Handle::current(),
    )
    .with_ready_grace(Duration::ZERO)
    .with_ready_failures(Arc::new(ReadFeedback::new(api)));
    for _ in 0..3 {
        assert!(lib.open(PATH).await.is_err());
    }
    let feedback = feedback_after(&vault, 1).await;
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert_eq!(vault.feedback.lock().unwrap().len(), 1, "{feedback:?}");
    assert_eq!(feedback[0].reason, "size_mismatch");
    assert_eq!(feedback[0].advertised_size, data.len() as i64 + 1000);
    assert_eq!(feedback[0].actual_size, data.len() as i64);
}

/// A post that fails is retried on the next failing read; a success is not
/// repeated.
#[test]
fn a_failed_post_is_retried_and_a_sent_one_is_not() {
    struct Flaky {
        fail_first: std::sync::atomic::AtomicBool,
        posted: std::sync::Mutex<Vec<Feedback>>,
    }
    impl ReadyApi for Flaky {
        fn list(
            &self,
            _: &str,
            _: usize,
            _: Option<&str>,
        ) -> Result<nzbvfs_ready::ListOutcome, nzbvfs_ready::ApiError> {
            unreachable!()
        }
        fn changes(
            &self,
            _: i64,
            _: usize,
        ) -> Result<nzbvfs_ready::ChangesOutcome, nzbvfs_ready::ApiError> {
            unreachable!()
        }
        fn fetch_nzb(&self, _: &str, _: &str) -> Result<Vec<u8>, nzbvfs_ready::ApiError> {
            unreachable!()
        }
        fn feedback(&self, feedback: &Feedback) -> Result<(), nzbvfs_ready::ApiError> {
            if self
                .fail_first
                .swap(false, std::sync::atomic::Ordering::SeqCst)
            {
                return Err(nzbvfs_ready::ApiError::transient("HTTP 503"));
            }
            self.posted.lock().unwrap().push(feedback.clone());
            Ok(())
        }
    }
    let api = Arc::new(Flaky {
        fail_first: true.into(),
        posted: Default::default(),
    });
    let sink = ReadFeedback::new(api.clone());
    let failure = ReadyReadFailure {
        path: PATH.into(),
        binding: ReadyBinding {
            slot: "m1".into(),
            path: "/Movies/Heat (1995)/Heat (1995).mkv".into(),
            title_key: "Movies/heat (1995)".into(),
            release_id: "rel-m1".into(),
            nzb_sha256: "ab".repeat(32),
            member_index: 0,
            size: 10,
            mtime: 0,
            binding_rev: 3,
        },
        reason: ReadyFailureReason::MissingArticles,
        offset: Some(4096),
        actual_size: None,
        detail: "article missing".into(),
    };
    assert!(!sink.post(&failure), "the first post fails");
    assert!(sink.post(&failure), "and is retried");
    assert!(!sink.post(&failure), "then never repeated");
    let other_rev = ReadyReadFailure {
        binding: ReadyBinding {
            binding_rev: 4,
            ..failure.binding.clone()
        },
        ..failure.clone()
    };
    assert!(sink.post(&other_rev));
    assert_eq!(api.posted.lock().unwrap().len(), 2);
}
