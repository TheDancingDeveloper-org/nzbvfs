//! WI-4506: the intake completeness verdict, from fake STAT answers.

use std::collections::HashSet;

use nzbvfs_engine::completeness::{
    Mode, Verdict, articles_checked, check_intake, check_release, check_release_mode,
};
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

/// A sampled check STATs far fewer articles than a full one, and a clean
/// sample reports Complete.
#[tokio::test]
async fn a_sampled_check_of_a_clean_release_stats_only_the_sample() {
    let l = layout(100, 1000, Some(10));
    let full = check_release(&missing(&[]), &l, 4).await;
    let sampled = check_release_mode(&missing(&[]), &l, 4, Mode::Sampled { stride: 20 }).await;
    assert_eq!(sampled.verdict, Verdict::Complete);
    // 1, 21, 41, 61, 81 and 100: no recovery articles.
    assert_eq!(sampled.counts.data_total, 6);
    assert_eq!(sampled.counts.recovery_total, 0);
    assert!(sampled.counts.articles() < full.counts.articles());
}

/// One missing sampled article escalates to the full check, which sees every
/// article and rules on the real damage.
#[tokio::test]
async fn a_missing_sampled_article_escalates_to_a_full_check() {
    let l = layout(100, 1000, Some(10));
    // d1 is in the sample; d2 is not, so only the full pass can find it.
    let report = check_release_mode(
        &missing(&["<d1@t>", "<d2@t>"]),
        &l,
        4,
        Mode::Sampled { stride: 20 },
    )
    .await;
    assert_eq!(report.counts.data_total, 100);
    assert_eq!(report.counts.recovery_total, 4);
    assert_eq!(report.counts.data_missing, 2);
    assert!(matches!(
        report.verdict,
        Verdict::Degraded { missing: 2, .. }
    ));
}

/// A release with no PAR2 set is always checked in full.
#[tokio::test]
async fn a_release_without_par2_is_checked_in_full_even_when_sampling() {
    let l = layout(100, 1000, None);
    let report =
        check_release_mode(&missing(&["<d2@t>"]), &l, 4, Mode::Sampled { stride: 20 }).await;
    assert_eq!(report.counts.data_total, 100);
    assert!(matches!(report.verdict, Verdict::Unrecoverable { .. }));
}

#[tokio::test]
async fn the_articles_checked_counter_advances_by_the_stats_made() {
    let l = layout(20, 1000, Some(10));
    let before = articles_checked();
    let report = check_release(&missing(&[]), &l, 4).await;
    assert!(articles_checked() - before >= report.counts.articles());
}

/// WI-4519: a provider that answers 503 busy gives `Unknown` on every STAT.
/// That is Inconclusive, never Unrecoverable and never missing.
#[tokio::test]
async fn a_busy_provider_at_intake_is_inconclusive_not_failed() {
    struct Busy;
    impl ByteSource for Busy {
        async fn fetch(&self, _: &MessageId, _: SizeHint) -> Result<Decoded, ArticleError> {
            Err(ArticleError::Timeout)
        }
        async fn exists(&self, _: &MessageId) -> Presence {
            Presence::Unknown(ArticleError::Timeout)
        }
    }
    for l in [layout(20, 1000, None), layout(20, 1000, Some(10))] {
        let report = check_release(&Busy, &l, 4).await;
        assert_eq!(report.verdict, Verdict::Inconclusive);
        assert_eq!(report.counts.data_missing, 0);
        assert_eq!(report.counts.unknown, report.counts.articles());
    }
}

/// Counts STATs and the most in flight at once, each taking `LATENCY`.
struct Slow {
    now: std::sync::atomic::AtomicUsize,
    peak: std::sync::atomic::AtomicUsize,
    calls: std::sync::atomic::AtomicUsize,
    missing: HashSet<String>,
}

impl Slow {
    fn new(missing: &[&str]) -> Self {
        Slow {
            now: Default::default(),
            peak: Default::default(),
            calls: Default::default(),
            missing: missing.iter().map(|s| s.to_string()).collect(),
        }
    }
}

impl ByteSource for Slow {
    async fn fetch(&self, _: &MessageId, _: SizeHint) -> Result<Decoded, ArticleError> {
        Err(ArticleError::Timeout)
    }
    async fn exists(&self, id: &MessageId) -> Presence {
        use std::sync::atomic::Ordering::SeqCst;
        self.calls.fetch_add(1, SeqCst);
        let now = self.now.fetch_add(1, SeqCst) + 1;
        self.peak.fetch_max(now, SeqCst);
        tokio::time::sleep(std::time::Duration::from_millis(150)).await;
        self.now.fetch_sub(1, SeqCst);
        if self.missing.contains(id.as_str()) {
            Presence::Missing { tried: vec![] }
        } else {
            Presence::Present
        }
    }
}

/// WI-4523: intake keeps its whole window of STATs in flight, so the time for
/// a release is articles / window x latency, not articles x latency.
#[tokio::test(start_paused = true)]
async fn intake_keeps_its_window_of_stats_in_flight() {
    use std::sync::atomic::Ordering::SeqCst;
    let source = Slow::new(&[]);
    let started = tokio::time::Instant::now();
    // No PAR2, so the whole of 640 articles is STATted.
    let report = check_intake(&source, &layout(640, 1000, None), 64, None).await;
    assert_eq!(report.verdict, Verdict::Complete);
    assert_eq!(source.peak.load(SeqCst), 64);
    // 640 / 64 = 10 rounds of 150 ms, with a little slack.
    assert!(
        started.elapsed() < std::time::Duration::from_millis(1700),
        "{:?}",
        started.elapsed()
    );
}

/// WI-4523: a release with PAR2 STATs only the sample at intake.
#[tokio::test(start_paused = true)]
async fn intake_samples_a_release_with_par2() {
    use std::sync::atomic::Ordering::SeqCst;
    let source = Slow::new(&[]);
    let report = check_intake(&source, &layout(1000, 1000, Some(10)), 64, None).await;
    assert_eq!(report.verdict, Verdict::Complete);
    // First, last and every 20th: 51 of 1000, and no recovery articles.
    assert_eq!(source.calls.load(SeqCst), 51);
    assert!(report.sampled);
}

/// WI-4523: one missing sampled article escalates intake to a full check.
#[tokio::test(start_paused = true)]
async fn intake_escalates_to_a_full_check_on_a_sampled_miss() {
    use std::sync::atomic::Ordering::SeqCst;
    let source = Slow::new(&["<d1@t>", "<d2@t>"]);
    let report = check_intake(&source, &layout(100, 1000, Some(10)), 16, None).await;
    assert_eq!(report.counts.data_total, 100);
    assert_eq!(report.counts.data_missing, 2);
    assert!(matches!(
        report.verdict,
        Verdict::Degraded { missing: 2, .. }
    ));
    // The sample (6) plus the full pass (100 data + 4 recovery).
    assert_eq!(source.calls.load(SeqCst), 6 + 104);
}

/// WI-4523: a release without PAR2 is checked in full at intake, and a miss
/// in an article the sample would skip is still found.
#[tokio::test(start_paused = true)]
async fn intake_checks_a_release_without_par2_in_full() {
    use std::sync::atomic::Ordering::SeqCst;
    let source = Slow::new(&["<d2@t>"]);
    let report = check_intake(&source, &layout(100, 1000, None), 16, None).await;
    assert_eq!(source.calls.load(SeqCst), 100);
    assert!(matches!(report.verdict, Verdict::Unrecoverable { .. }));
}

const MIB: u64 = 1024 * 1024;

/// WI-4531: a sampled-clean release whose repair would exceed the cap is
/// checked in full, so damage the sample skipped is found at intake.
#[tokio::test]
async fn a_sampled_clean_over_cap_release_escalates_to_a_full_check() {
    // 600 MiB: over REPAIR_MAX_BYTES. d2 is outside the sample.
    let l = layout(600, MIB, Some(100));
    let report =
        check_release_mode(&missing(&["<d2@t>"]), &l, 8, Mode::Sampled { stride: 20 }).await;
    assert!(!report.sampled);
    assert_eq!(report.counts.data_total, 600);
    assert_eq!(report.counts.data_missing, 1);
    // Clean and over cap: still checked in full, and Complete.
    let report = check_release_mode(&missing(&[]), &l, 8, Mode::Sampled { stride: 20 }).await;
    assert!(!report.sampled);
    assert_eq!(report.counts.data_total, 600);
    assert_eq!(report.verdict, Verdict::Complete);
}

/// WI-4531: a full check finding a missing article whose repair is over the
/// cap fails the job (Unrecoverable) rather than passing it.
#[tokio::test]
async fn an_intake_check_of_a_damaged_over_cap_release_is_unrecoverable() {
    let l = layout(600, MIB, Some(100));
    let report = check_intake(&missing(&["<d2@t>"]), &l, 8, None).await;
    match report.verdict {
        Verdict::Unrecoverable { message } => assert!(message.contains("size limit"), "{message}"),
        other => panic!("{other:?}"),
    }
}

/// WI-4531: an under-cap release keeps the fast sampled path.
#[tokio::test]
async fn an_under_cap_release_stays_sampled() {
    let l = layout(100, MIB, Some(10));
    let report = check_intake(&missing(&[]), &l, 8, None).await;
    assert!(report.sampled);
    assert_eq!(report.counts.data_total, 6);
}

/// WI-4531: the cap counts every volume `repair_locked` loads, including one
/// no member reads. Used volumes (400 MiB) fit; all volumes (600 MiB) do not.
#[tokio::test]
async fn an_unread_volume_counts_toward_the_repair_cap() {
    let mut l = layout(400, MIB, Some(100));
    l.volumes.push(volume("extra.bin", "x", 200, MIB));
    // Clean sample: escalates to a full check rather than passing sampled.
    let report = check_release_mode(&missing(&[]), &l, 8, Mode::Sampled { stride: 20 }).await;
    assert!(!report.sampled);
    assert_eq!(report.counts.data_total, 400);
    assert_eq!(report.verdict, Verdict::Complete);
    // Damage found by the full check is Unrecoverable: repair would load all 600 MiB.
    let report = check_intake(&missing(&["<d2@t>"]), &l, 8, None).await;
    match report.verdict {
        Verdict::Unrecoverable { message } => assert!(message.contains("size limit"), "{message}"),
        other => panic!("{other:?}"),
    }
}
