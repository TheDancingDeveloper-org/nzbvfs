//! A fake nzbvault and fixture releases on one mock NNTP server.

#![allow(dead_code)]

use std::collections::HashMap;
use std::path::Path;
use std::sync::atomic::{AtomicI64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use atlas::config::UsenetServer;
use nzbvfs_article::{AtlasArticleSource, SourceConfig};
use nzbvfs_engine::Engine;
use nzbvfs_fixture::article::ArticleStore;
use nzbvfs_fixture::nntp::{MockNntpServer, MockServerConfig};
use nzbvfs_fixture::nzb::{self, NzbFile};
use nzbvfs_fixture::yenc::{self, PostOptions, PostedFile};
use nzbvfs_http::{FileReader, Library};
use nzbvfs_ready::{
    ApiError, ChangesOutcome, ChangesPage, Feedback, ListOutcome, ReadyApi, ReadyChange, ReadyItem,
    ReadyPage,
};
use sha2::{Digest, Sha256};

pub const POSTER: &str = "fixture <fixture@nzbvfs.invalid>";
pub const DATE: &str = "Wed, 18 Nov 2026 00:00:00 +0000";

pub fn media_bytes(len: usize, salt: usize) -> Vec<u8> {
    (0..len)
        .map(|n| {
            ((n + salt * 7919)
                .wrapping_mul(2_654_435_761)
                .rotate_left(13)
                >> 11) as u8
        })
        .collect()
}

pub fn sha_hex(bytes: &[u8]) -> String {
    Sha256::digest(bytes)
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect()
}

pub fn post_options() -> PostOptions {
    PostOptions {
        article_size: 16 * 1024,
        ..PostOptions::default()
    }
}

/// Post `files` to `store` and return the NZB document and what was posted.
pub fn post(store: &ArticleStore, files: &[(String, Vec<u8>)]) -> (Vec<u8>, Vec<PostedFile>) {
    let mut nzb_files = Vec::new();
    let mut posted = Vec::new();
    for (name, bytes) in files {
        let file = yenc::post_file(name, bytes, &post_options(), &mut |article| {
            store.insert(article)
        });
        nzb_files.push(NzbFile::from_posted(POSTER, DATE, &file));
        posted.push(file);
    }
    (nzb::render(&nzb_files).into_bytes(), posted)
}

/// A PAR2 set over `files` under their real names, returned as (name, bytes).
pub fn par2_for(dir: &Path, base: &str, files: &[(String, Vec<u8>)]) -> Vec<(String, Vec<u8>)> {
    for (name, bytes) in files {
        std::fs::write(dir.join(name), bytes).unwrap();
    }
    let sources: Vec<par_rs::SourceFile> = files
        .iter()
        .map(|(name, _)| par_rs::SourceFile::new(dir.join(name)))
        .collect();
    let create = par_rs::CreateOptions {
        slice_size: 4096,
        recovery_blocks: 4,
        volumes: par_rs::VolumeScheme::Uniform(1),
        ..Default::default()
    };
    let mut progress = |_stage: par_rs::CreateStage, _done: u64, _total: u64| {};
    let report = par_rs::create(&sources, dir, base, &create, None, &mut progress).unwrap();
    report
        .files
        .iter()
        .map(|path| {
            (
                path.file_name().unwrap().to_str().unwrap().to_string(),
                std::fs::read(path).unwrap(),
            )
        })
        .collect()
}

pub struct Nntp {
    pub store: ArticleStore,
    pub server: MockNntpServer,
}

impl Nntp {
    pub async fn start() -> Self {
        let store = ArticleStore::new();
        let server = MockNntpServer::start(store.clone(), MockServerConfig::default())
            .await
            .unwrap();
        Nntp { store, server }
    }

    pub fn engine(&self) -> Arc<Engine<AtlasArticleSource>> {
        let mut server = UsenetServer::new("127.0.0.1", "fixture", "fixture", self.server.port());
        server.ssl = Some(false);
        server.compress = Some(false);
        server.connections = Some(4);
        server.priority = 1;
        let source = Arc::new(AtlasArticleSource::with_config(
            &[server],
            SourceConfig::default(),
        ));
        Arc::new(Engine::with_default_capacity(source))
    }
}

/// An in-memory nzbvault: `/ready`, `/ready/changes`, NZBs and feedback.
#[derive(Default)]
pub struct Vault {
    pub items: Mutex<Vec<ReadyItem>>,
    pub changes: Mutex<Vec<ReadyChange>>,
    pub seq: AtomicI64,
    pub nzbs: Mutex<HashMap<String, Vec<u8>>>,
    pub feedback: Mutex<Vec<Feedback>>,
    pub fetches: AtomicUsize,
    pub lists: AtomicUsize,
    pub not_modified: AtomicUsize,
    /// `/ready/changes` with `since` below this answers 410.
    pub gone_below: AtomicI64,
    /// The next this-many NZB fetches fail transiently.
    pub fail_fetches: AtomicUsize,
    pub rev: AtomicI64,
}

impl Vault {
    pub fn new() -> Arc<Self> {
        Arc::new(Vault::default())
    }

    pub fn add_nzb(&self, bytes: Vec<u8>) -> String {
        let sha = sha_hex(&bytes);
        self.nzbs.lock().unwrap().insert(sha.clone(), bytes);
        sha
    }

    /// Bind (or rebind) a slot and log the change.
    pub fn bind(&self, mut item: ReadyItem) -> ReadyItem {
        item.binding_rev = self.rev.fetch_add(1, Ordering::SeqCst) + 1;
        {
            let mut items = self.items.lock().unwrap();
            items.retain(|i| i.slot != item.slot);
            items.push(item.clone());
            items.sort_by(|a, b| a.slot.cmp(&b.slot));
        }
        let seq = self.seq.fetch_add(1, Ordering::SeqCst) + 1;
        self.changes.lock().unwrap().push(ReadyChange {
            seq,
            action: "bind".into(),
            slot: item.slot.clone(),
            reason: String::new(),
            binding_rev: item.binding_rev,
            item: None,
        });
        item
    }

    pub fn unbind(&self, slot: &str) {
        self.items.lock().unwrap().retain(|i| i.slot != slot);
        let seq = self.seq.fetch_add(1, Ordering::SeqCst) + 1;
        self.changes.lock().unwrap().push(ReadyChange {
            seq,
            action: "unbind".into(),
            slot: slot.into(),
            reason: "gone".into(),
            binding_rev: 0,
            item: None,
        });
    }

    fn etag_of(page: &[ReadyItem], next: &str) -> String {
        sha_hex(format!("{page:?}{next}").as_bytes())
    }
}

impl ReadyApi for Vault {
    fn list(
        &self,
        cursor: &str,
        limit: usize,
        etag: Option<&str>,
    ) -> Result<ListOutcome, ApiError> {
        self.lists.fetch_add(1, Ordering::SeqCst);
        let seq = self.seq.load(Ordering::SeqCst);
        let items = self.items.lock().unwrap();
        let after: Vec<ReadyItem> = items
            .iter()
            .filter(|i| i.slot.as_str() > cursor)
            .cloned()
            .collect();
        let page: Vec<ReadyItem> = after.iter().take(limit).cloned().collect();
        let next = if after.len() > limit {
            page.last().unwrap().slot.clone()
        } else {
            String::new()
        };
        let tag = Self::etag_of(&page, &next);
        if etag == Some(tag.as_str()) {
            self.not_modified.fetch_add(1, Ordering::SeqCst);
            return Ok(ListOutcome::NotModified { seq });
        }
        Ok(ListOutcome::Page {
            page: ReadyPage {
                items: page,
                next_cursor: next,
            },
            etag: Some(tag),
            seq,
        })
    }

    fn changes(&self, since: i64, limit: usize) -> Result<ChangesOutcome, ApiError> {
        if since < self.gone_below.load(Ordering::SeqCst) {
            return Ok(ChangesOutcome::Gone);
        }
        let changes = self.changes.lock().unwrap();
        let items = self.items.lock().unwrap();
        let after: Vec<&ReadyChange> = changes.iter().filter(|c| c.seq > since).collect();
        let mut page = ChangesPage {
            next_seq: since,
            has_more: after.len() > limit,
            changes: Vec::new(),
        };
        for change in after.into_iter().take(limit) {
            let mut change = change.clone();
            if change.action == "bind" {
                change.item = items.iter().find(|i| i.slot == change.slot).cloned();
            }
            page.next_seq = change.seq;
            page.changes.push(change);
        }
        Ok(ChangesOutcome::Changes(page))
    }

    fn fetch_nzb(&self, _release_id: &str, sha256: &str) -> Result<Vec<u8>, ApiError> {
        self.fetches.fetch_add(1, Ordering::SeqCst);
        if self
            .fail_fetches
            .try_update(Ordering::SeqCst, Ordering::SeqCst, |n| n.checked_sub(1))
            .is_ok()
        {
            return Err(ApiError::transient("HTTP 503"));
        }
        self.nzbs
            .lock()
            .unwrap()
            .get(sha256)
            .cloned()
            .ok_or_else(|| ApiError::fatal("HTTP 404"))
    }

    fn feedback(&self, feedback: &Feedback) -> Result<(), ApiError> {
        self.feedback.lock().unwrap().push(feedback.clone());
        Ok(())
    }
}

pub fn movie(slot: &str, title: &str, year: i64, sha: &str, inner: &str, size: usize) -> ReadyItem {
    ReadyItem {
        slot: slot.into(),
        title_id: format!("title-{slot}"),
        media_type: "movie".into(),
        tmdb_id: 100,
        title: title.into(),
        year,
        release_id: format!("rel-{slot}"),
        nzb_sha256: sha.into(),
        inner_name: inner.into(),
        container: "mkv".into(),
        size: size as i64,
        facts_version: 1,
        slot_since: 1_700_000_000,
        ..ReadyItem::default()
    }
}

pub fn episode(slot: &str, show: &str, season: i64, ep: i64, sha: &str, size: usize) -> ReadyItem {
    ReadyItem {
        slot: slot.into(),
        title_id: format!("show-{show}"),
        media_type: "tv".into(),
        tvdb_id: 7,
        title: show.into(),
        season,
        episode: ep,
        release_id: format!("rel-{slot}"),
        nzb_sha256: sha.into(),
        container: "mkv".into(),
        size: size as i64,
        facts_version: 1,
        slot_since: 1_700_000_000,
        ..ReadyItem::default()
    }
}

/// Read a whole file through a [`FileReader`].
pub async fn read_all(reader: &dyn FileReader) -> Vec<u8> {
    let mut out = Vec::new();
    let mut buf = vec![0u8; 64 * 1024];
    loop {
        let n = reader.read_at(out.len() as u64, &mut buf).await.unwrap();
        if n == 0 {
            break;
        }
        out.extend_from_slice(&buf[..n]);
    }
    out
}

/// Open and read a served path.
pub async fn read_path(library: &dyn Library, path: &str) -> Vec<u8> {
    let reader = library
        .open(path)
        .await
        .unwrap()
        .unwrap_or_else(|| panic!("{path} is not served"));
    let bytes = read_all(reader.as_ref()).await;
    assert_eq!(
        bytes.len() as u64,
        reader.size(),
        "{path}: size == bytes read"
    );
    bytes
}
