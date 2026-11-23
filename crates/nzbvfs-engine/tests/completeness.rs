//! WI-4506: the intake completeness verdict, from fake STAT answers.

use std::collections::HashSet;

use nzbvfs_engine::completeness::{Verdict, check_release};
use nzbvfs_engine::{
    ArticleError, ByteSource, Chunk, Container, Decoded, Layout, MemberLayout, MessageId,
    ParityFileLayout, ParityLayout, Presence, SegmentRef, SizeHint, VolumeLayout,
};

struct Stat {
    missing: HashSet<String>,
}

impl ByteSource for Stat {
    async fn fetch(&self, _id: &MessageId, _hint: SizeHint) -> Result<Decoded, ArticleError> {
        Err(ArticleError::Timeout)
    }

    async fn exists(&self, id: &MessageId) -> Presence {
        if self.missing.contains(id.as_str()) {
            Presence::Missing {
                tried: vec!["s".into()],
            }
        } else {
            Presence::Present
        }
    }
}

fn volume(name: &str, prefix: &str, segments: u32, seg_bytes: u64) -> VolumeLayout {
    VolumeLayout {
        name: name.into(),
        length: u64::from(segments) * seg_bytes,
        segments: (1..=segments)
            .map(|n| SegmentRef {
                message_id: format!("<{prefix}{n}@t>"),
                number: n,
                encoded_bytes: seg_bytes,
            })
            .collect(),
    }
}

/// One plain file of `segments` articles, optionally with PAR2 of `blocks`
/// recovery blocks (block size = one article) spread over 4 articles.
fn layout(segments: u32, seg_bytes: u64, blocks: Option<usize>) -> Layout {
    let data = volume("movie.mkv", "d", segments, seg_bytes);
    let size = data.length;
    Layout {
        version: 3,
        container: Container::Plain,
        members: vec![MemberLayout {
            name: "movie.mkv".into(),
            size,
            chunks: vec![Chunk {
                volume: 0,
                data_start: 0,
                len: size,
                iv: None,
            }],
        }],
        volumes: vec![data],
        parity: blocks.map(|usable| ParityLayout {
            set_id: [1; 16],
            block_size: seg_bytes,
            usable_recovery: usable,
            index: volume("x.par2", "i", 1, 100),
            volumes: vec![volume("x.vol0+9.par2", "r", 3, 1000)],
            files: vec![ParityFileLayout {
                name: "movie.mkv".into(),
                size,
                first_slice: 0,
                slices: u64::from(segments),
                md5_16k: [0; 16],
            }],
        }),
        crypt: None,
    }
}

fn missing(ids: &[&str]) -> Stat {
    Stat {
        missing: ids.iter().map(|s| s.to_string()).collect(),
    }
}

#[tokio::test]
async fn a_complete_release_is_complete() {
    let report = check_release(&missing(&[]), &layout(20, 1000, Some(10)), 4).await;
    assert_eq!(report.verdict, Verdict::Complete);
    assert_eq!(report.counts.data_total, 20);
}

#[tokio::test]
async fn missing_within_par2_capacity_is_degraded() {
    let report = check_release(&missing(&["<d3@t>"]), &layout(20, 1000, Some(10)), 4).await;
    assert!(
        matches!(report.verdict, Verdict::Degraded { missing: 1, .. }),
        "{:?}",
        report.verdict
    );
}

#[tokio::test]
async fn missing_beyond_par2_capacity_is_unrecoverable_with_a_message() {
    let ids: Vec<String> = (1..=6).map(|n| format!("<d{n}@t>")).collect();
    let refs: Vec<&str> = ids.iter().map(String::as_str).collect();
    let report = check_release(&missing(&refs), &layout(20, 1000, Some(4)), 4).await;
    match report.verdict {
        Verdict::Unrecoverable { message } => {
            assert!(message.starts_with("6 articles missing, "), "{message}")
        }
        other => panic!("{other:?}"),
    }
}

#[tokio::test]
async fn missing_with_no_par2_is_unrecoverable() {
    let report = check_release(&missing(&["<d1@t>"]), &layout(20, 1000, None), 4).await;
    assert!(matches!(report.verdict, Verdict::Unrecoverable { .. }));
}

#[tokio::test]
async fn a_single_file_too_large_to_repair_is_unrecoverable() {
    // 600 articles of 1 MiB: 600 MiB, over REPAIR_MAX_BYTES.
    let report = check_release(
        &missing(&["<d5@t>"]),
        &layout(600, 1024 * 1024, Some(100)),
        8,
    )
    .await;
    match report.verdict {
        Verdict::Unrecoverable { message } => assert!(message.contains("size limit"), "{message}"),
        other => panic!("{other:?}"),
    }
    // The same file with nothing missing is fine however large it is.
    let report = check_release(&missing(&[]), &layout(600, 1024 * 1024, Some(100)), 8).await;
    assert_eq!(report.verdict, Verdict::Complete);
}

#[tokio::test]
async fn unanswered_stats_are_inconclusive_not_failed() {
    struct Mute;
    impl ByteSource for Mute {
        async fn fetch(&self, _: &MessageId, _: SizeHint) -> Result<Decoded, ArticleError> {
            Err(ArticleError::Timeout)
        }
    }
    let report = check_release(&Mute, &layout(20, 1000, None), 4).await;
    assert_eq!(report.verdict, Verdict::Inconclusive);
}
