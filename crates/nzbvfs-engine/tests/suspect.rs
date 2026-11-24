//! WI-4533: a read that proves a release incomplete queues one full re-check.

use std::sync::Arc;

use nzbvfs_engine::{
    ArticleError, ByteSource, Chunk, Container, DEFAULT_MAX_OPEN, Decoded, Engine, Layout,
    MemberLayout, MessageId, Presence, SegmentRef, SizeHint, VolumeLayout,
};

struct Gone;

impl ByteSource for Gone {
    async fn fetch(&self, _id: &MessageId, _hint: SizeHint) -> Result<Decoded, ArticleError> {
        Err(ArticleError::Missing {
            tried: vec!["s".into()],
        })
    }

    async fn exists(&self, _id: &MessageId) -> Presence {
        Presence::Missing {
            tried: vec!["s".into()],
        }
    }
}

fn layout() -> Layout {
    let volume = VolumeLayout {
        name: "movie.mkv".into(),
        length: 4000,
        segments: (1..=4)
            .map(|n| SegmentRef {
                message_id: format!("<d{n}@t>"),
                number: n,
                encoded_bytes: 1000,
            })
            .collect(),
    };
    Layout {
        version: 3,
        container: Container::Plain,
        members: vec![MemberLayout {
            name: "movie.mkv".into(),
            size: 4000,
            chunks: vec![Chunk {
                volume: 0,
                data_start: 0,
                len: 4000,
                iv: None,
            }],
        }],
        volumes: vec![volume],
        parity: None,
        crypt: None,
    }
}

#[tokio::test]
async fn a_missing_article_read_queues_one_recheck() {
    let engine = Engine::new(Arc::new(Gone), DEFAULT_MAX_OPEN);
    let release = engine.reopen("rel", layout(), None).unwrap();
    let member = release.member(0).unwrap();
    let mut buf = vec![0u8; 100];
    assert!(member.read_at(0, &mut buf).await.is_err());
    assert!(member.read_at(2000, &mut buf).await.is_err());
    assert_eq!(engine.take_recheck_requests(), vec!["rel".to_string()]);
    // At most once per release: a later failure queues nothing.
    assert!(member.read_at(0, &mut buf).await.is_err());
    assert!(engine.take_recheck_requests().is_empty());
}

#[test]
fn only_incomplete_release_failures_are_suspect() {
    use nzbvfs_engine::ReadError;
    use nzbvfs_engine::suspect::is_suspect_failure;
    assert!(is_suspect_failure(&ReadError::RepairNotCovered));
    // Matching is on the type, not the text: a lookalike message is not suspect.
    assert!(!is_suspect_failure(&ReadError::Repair {
        detail: "the PAR2 set does not cover this volume".into()
    }));
    assert!(!is_suspect_failure(&ReadError::RepairPending {
        id: "x".into()
    }));
    assert!(!is_suspect_failure(&ReadError::Article(
        ArticleError::Timeout
    )));
}

#[tokio::test]
async fn seen_shrinks_when_a_recheck_finishes_and_a_later_failure_requeues() {
    let engine = Engine::new(Arc::new(Gone), DEFAULT_MAX_OPEN);
    let release = engine.reopen("rel", layout(), None).unwrap();
    let member = release.member(0).unwrap();
    let mut buf = vec![0u8; 100];
    for _ in 0..5 {
        assert!(member.read_at(0, &mut buf).await.is_err());
    }
    assert_eq!(engine.recheck_tracked(), 1, "many failures, one entry");
    assert_eq!(engine.take_recheck_requests().len(), 1);
    // Taken but not finished: still guarded.
    assert_eq!(engine.recheck_tracked(), 1);
    engine.finish_recheck("rel");
    assert_eq!(engine.recheck_tracked(), 0, "seen shrinks after the pass");
    assert!(member.read_at(0, &mut buf).await.is_err());
    assert_eq!(engine.take_recheck_requests(), vec!["rel".to_string()]);
}
