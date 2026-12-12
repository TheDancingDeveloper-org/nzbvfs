//! Media facts for `nzbvfs probe` (WI-5513, ED-2): what an NZB holds, in the
//! shape of nzbvault's `ProbeFacts` (`internal/verify/wd1/probe.go`), which
//! verify-bridge posts to `/verifier/facts`.
//!
//! The NZB is opened exactly as the ready intake opens it
//! ([`open_and_check`](crate::open_and_check): PAR2 deobfuscation,
//! `Engine::open_named`, the intake completeness check) and the member is
//! picked by the same rule ([`choose_member`](crate::choose_member) with no
//! advertised name or size). So `size` is the size the ready tree serves for
//! the slot, and `inner_name` is the member it serves.
//!
//! Outcomes:
//!
//! - facts, playable: `kind` `direct` (a plain posting) or `rar_store` (a
//!   stored RAR or 7z set), `video: true`.
//! - facts, not playable but final: `nested` (an archive inside), `iso`,
//!   `encrypted` (no usable password), `unplayable` (no video member, or the
//!   release cannot be served), `video: false`, with a `reason`.
//! - [`ProbeFailure::Transient`]: the provider did not answer, or articles
//!   are missing; a later probe may differ.
//! - [`ProbeFailure::BadInput`]: the NZB itself is unusable.

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use nzbvfs_engine::{
    ArticleError, ArticleSource, ByteSource, Container, Decoded, Engine, Layout, MessageId,
    OpenError, Presence, SizeHint,
};
use nzbvfs_nzb::Nzb;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::api::ReadyItem;
use crate::sync::{OpenFailure, choose_member, is_video, open_and_check};

/// The facts schema this probe writes (`facts_version`).
pub const FACTS_VERSION: i64 = 1;

/// How much of the stream `head_sha256` covers.
pub const HEAD_BYTES: u64 = 64 * 1024;

/// nzbvault's `ProbeFacts`, plus an optional `reason` for a release that is
/// not playable. Field for field the JSON verify-bridge reads.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProbeFacts {
    pub facts_version: i64,
    pub planner: String,
    pub kind: String,
    pub inner_name: String,
    pub container: String,
    pub size: i64,
    pub video: bool,
    pub head_sha256: String,
    pub articles_read: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
}

/// `nzbvfs-<version>`, the `planner` the facts carry.
pub fn planner() -> String {
    format!("nzbvfs-{}", env!("CARGO_PKG_VERSION"))
}

/// How to probe.
#[derive(Clone, Debug)]
pub struct ProbeOptions {
    /// Hash the first [`HEAD_BYTES`] of a playable member.
    pub head_hash: bool,
    pub facts_version: i64,
    /// STATs in flight for the completeness check.
    pub intake_concurrency: usize,
}

impl Default for ProbeOptions {
    fn default() -> Self {
        ProbeOptions {
            head_hash: true,
            facts_version: FACTS_VERSION,
            intake_concurrency: 8,
        }
    }
}

/// A probe that gave no facts.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ProbeFailure {
    /// The provider timed out or refused, or articles are missing: exit 1.
    Transient(String),
    /// The NZB is unusable: exit 2.
    BadInput(String),
}

impl std::fmt::Display for ProbeFailure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            ProbeFailure::Transient(message) | ProbeFailure::BadInput(message) => {
                f.write_str(message)
            }
        }
    }
}

impl std::error::Error for ProbeFailure {}

/// An article source that counts the bodies it fetches (`articles_read`).
/// STATs are not counted.
pub struct Counted<S> {
    inner: S,
    fetched: Arc<AtomicU64>,
}

impl<S> Counted<S> {
    pub fn new(inner: S) -> Self {
        Counted {
            inner,
            fetched: Arc::new(AtomicU64::new(0)),
        }
    }

    /// The counter, shared with the source.
    pub fn counter(&self) -> Arc<AtomicU64> {
        self.fetched.clone()
    }
}

impl<S: ArticleSource> ArticleSource for Counted<S> {
    async fn fetch(&self, id: &MessageId, hint: SizeHint) -> Result<Decoded, ArticleError> {
        self.fetched.fetch_add(1, Ordering::Relaxed);
        self.inner.fetch(id, hint).await
    }

    async fn exists(&self, id: &MessageId) -> Presence {
        self.inner.exists(id).await
    }
}

fn file_name(name: &str) -> &str {
    name.rsplit(['/', '\\']).next().unwrap_or(name)
}

fn extension(name: &str) -> String {
    file_name(name)
        .rsplit_once('.')
        .map(|(_, ext)| ext.to_ascii_lowercase())
        .unwrap_or_default()
}

const ARCHIVE_EXTENSIONS: [&str; 5] = ["rar", "7z", "zip", "r00", "001"];
const DISC_EXTENSIONS: [&str; 2] = ["iso", "img"];

fn is_archive_name(name: &str) -> bool {
    let ext = extension(name);
    ARCHIVE_EXTENSIONS.contains(&ext.as_str())
        || (ext.len() == 3 && ext.starts_with('r') && ext[1..].bytes().all(|b| b.is_ascii_digit()))
}

/// The kind of a release that opened: from its container and the member the
/// ready tree would serve. `None` when there is no member at all.
pub fn kind_of(layout: &Layout) -> Option<(usize, &'static str, Option<String>)> {
    let index = choose_member(layout, &ReadyItem::default())?;
    let name = &layout.members[index].name;
    let (kind, reason) = if is_video(name) {
        let kind = match layout.container {
            Container::Plain => "direct",
            Container::Rar4 | Container::Rar5 | Container::SevenZip => "rar_store",
        };
        (kind, None)
    } else if DISC_EXTENSIONS.contains(&extension(name).as_str()) {
        ("iso", Some("the release holds a disc image".to_string()))
    } else if is_archive_name(name) {
        (
            "nested",
            Some("the release holds an archive inside its archive".to_string()),
        )
    } else {
        (
            "unplayable",
            Some("the release holds no video file".to_string()),
        )
    };
    Some((index, kind, reason))
}

fn not_playable(options: &ProbeOptions, kind: &str, reason: String) -> ProbeFacts {
    ProbeFacts {
        facts_version: options.facts_version,
        planner: planner(),
        kind: kind.into(),
        inner_name: String::new(),
        container: String::new(),
        size: 0,
        video: false,
        head_sha256: String::new(),
        articles_read: 0,
        reason: Some(reason),
    }
}

fn mentions_crypt(text: &str) -> bool {
    let text = text.to_ascii_lowercase();
    text.contains("encrypt") || text.contains("password")
}

/// What an [`OpenFailure`] means for a probe: final facts, or no facts.
fn failure_facts(options: &ProbeOptions, failure: OpenFailure) -> Result<ProbeFacts, ProbeFailure> {
    match failure {
        OpenFailure::Transient(message) => Err(ProbeFailure::Transient(message)),
        // Missing articles may come back (another provider, a later fill):
        // the bridge counts them as article_missing and retries.
        OpenFailure::Incomplete(message) => Err(ProbeFailure::Transient(format!(
            "articles missing: {message}"
        ))),
        // Worded so verify-bridge's stderr classifier files it as nntp_auth.
        OpenFailure::Open(OpenError::Article(ArticleError::Auth)) => Err(ProbeFailure::Transient(
            "open: NNTP authentication failed: a provider refused the login".into(),
        )),
        OpenFailure::Open(OpenError::Article(error)) => {
            Err(ProbeFailure::Transient(format!("open: {error}")))
        }
        OpenFailure::Open(OpenError::Nzb { detail }) => {
            Err(ProbeFailure::BadInput(format!("NZB is unusable: {detail}")))
        }
        OpenFailure::Open(
            error @ (OpenError::Unsupported { .. } | OpenError::InvalidLayout { .. }),
        ) => {
            let text = error.to_string();
            let kind = if mentions_crypt(&text) {
                "encrypted"
            } else {
                "unplayable"
            };
            Ok(not_playable(options, kind, text))
        }
        OpenFailure::Open(error @ OpenError::SizeMismatch { .. }) => {
            Ok(not_playable(options, "unplayable", error.to_string()))
        }
    }
}

/// Probe `nzb`: open it as the ready intake does and report its facts.
/// `fetched` is the body counter of the engine's source ([`Counted`]).
///
/// The engine's open future is not `Send`; run this where that is fine (a
/// current-thread runtime, or `Handle::block_on` on a blocking thread).
pub async fn probe<S: ByteSource>(
    engine: Arc<Engine<S>>,
    release_id: &str,
    nzb: Nzb,
    options: &ProbeOptions,
    fetched: &AtomicU64,
) -> Result<ProbeFacts, ProbeFailure> {
    if nzb.files.is_empty() {
        return Err(ProbeFailure::BadInput("NZB lists no files".into()));
    }
    let opened = open_and_check(
        engine,
        release_id.to_string(),
        release_id.to_string(),
        nzb,
        options.intake_concurrency.max(1),
    )
    .await;
    let release = match opened {
        Ok(release) => release,
        Err(failure) => {
            let mut facts = failure_facts(options, failure)?;
            facts.articles_read = fetched.load(Ordering::Relaxed) as i64;
            return Ok(facts);
        }
    };
    let layout = release.layout();
    let Some((index, kind, reason)) = kind_of(layout) else {
        let mut facts = not_playable(options, "unplayable", "the release has no member".into());
        facts.articles_read = fetched.load(Ordering::Relaxed) as i64;
        return Ok(facts);
    };
    let member_layout = &layout.members[index];
    let video = reason.is_none();
    let mut head_sha256 = String::new();
    if video && options.head_hash {
        let member = release
            .member(index)
            .ok_or_else(|| ProbeFailure::Transient(format!("member {index} is not open")))?;
        let want = member.size().min(HEAD_BYTES) as usize;
        let mut head = vec![0u8; want];
        let mut have = 0usize;
        while have < want {
            match member.read_at(have as u64, &mut head[have..]).await {
                Ok(0) => break,
                Ok(n) => have += n,
                Err(error) => {
                    return Err(ProbeFailure::Transient(format!(
                        "reading the head of {:?}: {error}",
                        file_name(&member_layout.name)
                    )));
                }
            }
        }
        if have < want {
            return Err(ProbeFailure::Transient(format!(
                "the head of {:?} ended after {have} of {want} bytes",
                file_name(&member_layout.name)
            )));
        }
        head_sha256 = Sha256::digest(&head)
            .iter()
            .map(|b| format!("{b:02x}"))
            .collect();
    }
    Ok(ProbeFacts {
        facts_version: options.facts_version,
        planner: planner(),
        kind: kind.into(),
        inner_name: member_layout.name.clone(),
        container: extension(&member_layout.name),
        size: i64::try_from(member_layout.size).unwrap_or(i64::MAX),
        video,
        head_sha256,
        articles_read: fetched.load(Ordering::Relaxed) as i64,
        reason,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use nzbvfs_engine::MemberLayout;

    fn layout(container: Container, members: &[(&str, u64)]) -> Layout {
        Layout {
            version: nzbvfs_engine::LAYOUT_VERSION,
            container,
            members: members
                .iter()
                .map(|(name, size)| MemberLayout {
                    name: (*name).into(),
                    size: *size,
                    chunks: Vec::new(),
                })
                .collect(),
            volumes: Vec::new(),
            parity: None,
            crypt: None,
        }
    }

    #[test]
    fn kinds_follow_the_container_and_the_served_member() {
        let plain = layout(Container::Plain, &[("a.nfo", 10), ("Movie.mkv", 500)]);
        assert_eq!(kind_of(&plain).map(|k| (k.0, k.1)), Some((1, "direct")));
        let rar = layout(Container::Rar5, &[("Movie.mp4", 500)]);
        assert_eq!(kind_of(&rar).map(|k| k.1), Some("rar_store"));
        let iso = layout(Container::Rar5, &[("Disc.iso", 500)]);
        assert_eq!(kind_of(&iso).map(|k| k.1), Some("iso"));
        let nested = layout(Container::Rar4, &[("inner.rar", 500)]);
        assert_eq!(kind_of(&nested).map(|k| k.1), Some("nested"));
        let nested = layout(Container::Rar4, &[("inner.r07", 500)]);
        assert_eq!(kind_of(&nested).map(|k| k.1), Some("nested"));
        let other = layout(Container::Plain, &[("setup.exe", 500)]);
        let (_, kind, reason) = kind_of(&other).unwrap();
        assert_eq!(kind, "unplayable");
        assert!(reason.is_some());
        assert!(kind_of(&layout(Container::Plain, &[])).is_none());
    }

    #[test]
    fn open_failures_map_to_exit_classes() {
        let options = ProbeOptions::default();
        let encrypted = failure_facts(
            &options,
            OpenFailure::Open(OpenError::Unsupported {
                reason: "RAR4 member is encrypted".into(),
            }),
        )
        .unwrap();
        assert_eq!(
            (encrypted.kind.as_str(), encrypted.video),
            ("encrypted", false)
        );
        assert!(encrypted.facts_version >= 1 && encrypted.reason.is_some());
        let unsupported = failure_facts(
            &options,
            OpenFailure::Open(OpenError::Unsupported {
                reason: "ZIP archives are not supported yet".into(),
            }),
        )
        .unwrap();
        assert_eq!(unsupported.kind, "unplayable");
        assert!(matches!(
            failure_facts(&options, OpenFailure::Incomplete("2 missing".into())),
            Err(ProbeFailure::Transient(m)) if m.contains("articles missing")
        ));
        assert!(matches!(
            failure_facts(
                &options,
                OpenFailure::Open(OpenError::Article(ArticleError::Missing { tried: vec![] }))
            ),
            Err(ProbeFailure::Transient(_))
        ));
        assert!(matches!(
            failure_facts(
                &options,
                OpenFailure::Open(OpenError::Nzb {
                    detail: "empty".into()
                })
            ),
            Err(ProbeFailure::BadInput(_))
        ));
    }

    #[test]
    fn facts_serialize_as_nzbvaults_probe_facts() {
        let facts = ProbeFacts {
            facts_version: 1,
            planner: planner(),
            kind: "direct".into(),
            inner_name: "Movie.mkv".into(),
            container: "mkv".into(),
            size: 12345,
            video: true,
            head_sha256: "ab".into(),
            articles_read: 3,
            reason: None,
        };
        let json = serde_json::to_value(&facts).unwrap();
        let mut keys: Vec<&String> = json.as_object().unwrap().keys().collect();
        keys.sort();
        assert_eq!(
            keys,
            [
                "articles_read",
                "container",
                "facts_version",
                "head_sha256",
                "inner_name",
                "kind",
                "planner",
                "size",
                "video"
            ]
        );
        assert!(facts.planner.starts_with("nzbvfs-"));
    }
}
