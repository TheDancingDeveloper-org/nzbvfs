//! The articles a mock server serves, and the on-disk form the binary reloads.

use std::collections::BTreeMap;
use std::fs;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::{Arc, RwLock};

use serde::{Deserialize, Serialize};

/// One posted article: the wire body (yEnc text) and the headers `ARTICLE`
/// answers with.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Article {
    pub message_id: String,
    pub subject: String,
    pub from: String,
    pub date: String,
    pub groups: Vec<String>,
    #[serde(skip)]
    pub body: Vec<u8>,
}

impl Article {
    pub fn new(message_id: impl Into<String>, subject: impl Into<String>, body: Vec<u8>) -> Self {
        Article {
            message_id: message_id.into(),
            subject: subject.into(),
            from: "fixture <fixture@nzbvfs.invalid>".into(),
            date: "Wed, 18 Nov 2026 00:00:00 +0000".into(),
            groups: vec!["alt.binaries.fixture".into()],
            body,
        }
    }
}

/// What an `ARTICLE` answers before the blank line.
pub fn article_headers(article: &Article) -> Vec<(String, String)> {
    vec![
        ("Path".into(), "nzbvfs.fixture!not-for-mail".into()),
        ("From".into(), article.from.clone()),
        ("Newsgroups".into(), article.groups.join(",")),
        ("Subject".into(), article.subject.clone()),
        ("Date".into(), article.date.clone()),
        ("Message-ID".into(), article.message_id.clone()),
    ]
}

/// A shared, ordered set of articles. Cloning it shares the same map, which is
/// how several mock servers serve one post with different missing-id sets.
#[derive(Clone, Debug, Default)]
pub struct ArticleStore {
    inner: Arc<RwLock<BTreeMap<String, Article>>>,
}

impl ArticleStore {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn insert(&self, article: Article) {
        self.inner
            .write()
            .expect("article store poisoned")
            .insert(article.message_id.clone(), article);
    }

    pub fn get(&self, message_id: &str) -> Option<Article> {
        self.inner
            .read()
            .expect("article store poisoned")
            .get(message_id)
            .cloned()
    }

    pub fn contains(&self, message_id: &str) -> bool {
        self.inner
            .read()
            .expect("article store poisoned")
            .contains_key(message_id)
    }

    pub fn remove(&self, message_id: &str) -> Option<Article> {
        self.inner
            .write()
            .expect("article store poisoned")
            .remove(message_id)
    }

    pub fn ids(&self) -> Vec<String> {
        self.inner
            .read()
            .expect("article store poisoned")
            .keys()
            .cloned()
            .collect()
    }

    pub fn len(&self) -> usize {
        self.inner.read().expect("article store poisoned").len()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Damage the decoded bytes of one article while keeping its yEnc framing
    /// parseable: the payload changes, so the article CRC no longer matches.
    pub fn corrupt(&self, message_id: &str) -> io::Result<()> {
        let mut map = self.inner.write().expect("article store poisoned");
        let article = map.get_mut(message_id).ok_or_else(|| {
            io::Error::new(io::ErrorKind::NotFound, format!("no article {message_id}"))
        })?;
        corrupt_body(&mut article.body)
    }

    /// Write the store as `index.json` plus one raw body file per article.
    pub fn save(&self, dir: &Path) -> io::Result<()> {
        fs::create_dir_all(dir)?;
        let map = self.inner.read().expect("article store poisoned");
        let mut index = Vec::with_capacity(map.len());
        for (n, article) in map.values().enumerate() {
            let body_file = format!("{n:06}.body");
            fs::write(dir.join(&body_file), &article.body)?;
            index.push(IndexEntry {
                message_id: article.message_id.clone(),
                subject: article.subject.clone(),
                from: article.from.clone(),
                date: article.date.clone(),
                groups: article.groups.clone(),
                body_file,
            });
        }
        let json = serde_json::to_vec_pretty(&index)?;
        fs::write(dir.join("index.json"), json)?;
        Ok(())
    }

    /// Load a store written by [`ArticleStore::save`].
    pub fn load(dir: &Path) -> io::Result<Self> {
        let raw = fs::read(dir.join("index.json"))?;
        let index: Vec<IndexEntry> = serde_json::from_slice(&raw)?;
        let store = Self::new();
        for entry in index {
            let body = fs::read(dir.join(&entry.body_file))?;
            store.insert(Article {
                message_id: entry.message_id,
                subject: entry.subject,
                from: entry.from,
                date: entry.date,
                groups: entry.groups,
                body,
            });
        }
        Ok(store)
    }

    /// Where [`ArticleStore::save`] puts things under a fixture root.
    pub fn default_dir(root: &Path) -> PathBuf {
        root.join("articles")
    }
}

#[derive(Debug, Serialize, Deserialize)]
struct IndexEntry {
    message_id: String,
    subject: String,
    from: String,
    date: String,
    groups: Vec<String>,
    body_file: String,
}

fn corrupt_body(body: &mut [u8]) -> io::Result<()> {
    let mut line_start = 0usize;
    let mut payload_start = None;
    while line_start < body.len() {
        let line_end = body[line_start..]
            .iter()
            .position(|byte| *byte == b'\n')
            .map(|n| line_start + n + 1)
            .unwrap_or(body.len());
        let line = &body[line_start..line_end];
        if line.starts_with(b"=ybegin") || line.starts_with(b"=ypart") {
            payload_start = Some(line_end);
        }
        if line.starts_with(b"=yend") {
            break;
        }
        line_start = line_end;
    }
    let start = payload_start
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "no yEnc payload to corrupt"))?;

    let mut escaped = false;
    let mut at = start;
    while at < body.len() {
        let byte = body[at];
        if byte == b'\n' || byte == b'\r' {
            break;
        }
        if escaped {
            escaped = false;
            at += 1;
            continue;
        }
        if byte == b'=' {
            escaped = true;
            at += 1;
            continue;
        }
        body[at] = flip(byte);
        return Ok(());
    }
    Err(io::Error::new(
        io::ErrorKind::InvalidData,
        "no yEnc payload byte to corrupt",
    ))
}

/// Another byte that yEnc does not escape and that differs from `byte`.
fn flip(byte: u8) -> u8 {
    let special = |b: u8| matches!(b, 0 | 9 | 10 | 13 | 32 | 46 | 61);
    for delta in 1..=u8::MAX {
        let candidate = byte.wrapping_add(delta);
        if !special(candidate) {
            return candidate;
        }
    }
    b'A'
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn corrupting_an_article_changes_its_payload_only() {
        let store = ArticleStore::new();
        let body = b"=ybegin part=1 total=1 size=4 name=x\r\n=ypart begin=1 end=4\r\nABCD\r\n=yend size=4 part=1 pcrc32=00000000\r\n".to_vec();
        store.insert(Article::new("<a@x>", "x", body.clone()));
        store.corrupt("<a@x>").unwrap();
        let after = store.get("<a@x>").unwrap().body;
        assert_eq!(after.len(), body.len());
        let changed: Vec<usize> = after
            .iter()
            .zip(&body)
            .enumerate()
            .filter(|(_, (a, b))| a != b)
            .map(|(i, _)| i)
            .collect();
        assert_eq!(changed.len(), 1, "exactly one payload byte changes");
        let at = changed[0];
        assert!(
            body[at] != b'\r' && body[at] != b'\n' && body[at] != b'=',
            "changed byte is payload, not framing"
        );
        assert!(
            after.starts_with(b"=ybegin part=1 total=1 size=4 name=x\r\n=ypart begin=1 end=4\r\n")
        );
        assert!(after.ends_with(b"\r\n=yend size=4 part=1 pcrc32=00000000\r\n"));
    }

    #[test]
    fn save_and_load_round_trips_bodies() {
        let dir = tempfile::tempdir().unwrap();
        let store = ArticleStore::new();
        store.insert(Article::new("<a@x>", "subject", b"body-a".to_vec()));
        store.insert(Article::new("<b@x>", "subject", b"body-b".to_vec()));
        store.save(dir.path()).unwrap();
        let loaded = ArticleStore::load(dir.path()).unwrap();
        assert_eq!(loaded.len(), 2);
        assert_eq!(loaded.get("<a@x>").unwrap().body, b"body-a");
        assert_eq!(loaded.get("<b@x>").unwrap().subject, "subject");
    }
}
