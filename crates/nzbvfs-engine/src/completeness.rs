//! The completeness check at intake (WI-4506): STAT every article of every
//! member before a job is reported Completed, and decide whether what is
//! missing can be recovered from the release's PAR2 set.
//!
//! The decision is a pure function of the layout and the STAT answers
//! ([`assess`]); [`check_release`] gathers the answers. Nothing here changes
//! repair behaviour: it asks the same questions repair will ask later (is the
//! volume covered by name or unique length, does the set fit
//! the streamed-repair budget, are there enough recovery blocks) and answers them up
//! front.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::{AtomicU64, Ordering};

use tokio::sync::Semaphore;

use futures_util::StreamExt;
use futures_util::stream::FuturesOrdered;
use nzbvfs_article::priority::{FetchClass, with_class};

use crate::layout::Layout;
use crate::recovery::{Damage, StreamSettings, repair_set_exceeds};
use crate::source::{ByteSource, MessageId, Presence};

/// More than this share of Unknown answers makes the check inconclusive: a
/// provider that did not answer says nothing about the article.
pub const UNKNOWN_LIMIT_PERCENT: u64 = 2;

/// What the STAT pass found, by article class.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Counts {
    pub data_total: u64,
    pub data_missing: u64,
    pub recovery_total: u64,
    pub recovery_missing: u64,
    pub unknown: u64,
}

impl Counts {
    pub fn articles(&self) -> u64 {
        self.data_total + self.recovery_total
    }
}

/// The verdict for a release.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Verdict {
    /// Every data article is present.
    Complete,
    /// Articles are missing but the PAR2 set can rebuild them.
    Degraded { missing: u64, recoverable: u64 },
    /// Missing articles the set cannot rebuild. `message` is the SAB
    /// `fail_message`.
    Unrecoverable { message: String },
    /// Too many STATs went unanswered to say. The job proceeds as before.
    Inconclusive,
}

/// Everything the check learned.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Report {
    pub counts: Counts,
    pub verdict: Verdict,
    /// True when only a sample of the release was STATted (a clean sampled
    /// check). Its counts and verdict then cover the sample, not the release.
    pub sampled: bool,
    /// The first data article found missing, as (volume index, segment
    /// index): where a background repair starts.
    pub first_missing: Option<(usize, usize)>,
    /// Why the verdict is a reject, when it is one.
    pub reject: Option<RejectReason>,
}

fn base_name(name: &str) -> &str {
    name.rsplit('/').next().unwrap_or(name)
}

/// The distinct data volumes some member reads, in index order.
fn used_volumes(layout: &Layout) -> BTreeSet<usize> {
    layout
        .members
        .iter()
        .flat_map(|member| member.chunks.iter().map(|chunk| chunk.volume))
        .collect()
}

/// Whether the PAR2 set can place this volume: by name, or by length. When
/// several files share a length, the 16 KiB hash settles which is which at
/// repair time; that needs the volume's bytes, so it is allowed here rather
/// than guessed against.
fn covered(layout: &Layout, volume: usize) -> bool {
    let Some(par) = &layout.parity else {
        return false;
    };
    let target = &layout.volumes[volume];
    par.files
        .iter()
        .any(|file| base_name(&file.name) == base_name(&target.name) || file.size == target.length)
}

/// Why intake rejected a release, the label on the reject counter.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RejectReason {
    /// Articles are missing and the release has no PAR2 set.
    NoPar2,
    /// A damaged volume is outside the PAR2 set's coverage.
    NotCovered,
    /// More damaged blocks than the set's surviving recovery blocks.
    InsufficientBlocks,
    /// A run of adjacent missing articles around the repair target.
    AdjacentMissing,
    /// Damage beyond the streamed repair budget.
    OverBudget,
}

impl RejectReason {
    pub const ALL: [RejectReason; 5] = [
        RejectReason::NoPar2,
        RejectReason::NotCovered,
        RejectReason::InsufficientBlocks,
        RejectReason::AdjacentMissing,
        RejectReason::OverBudget,
    ];

    /// The stable metric label.
    pub fn label(self) -> &'static str {
        match self {
            RejectReason::NoPar2 => "no_par2",
            RejectReason::NotCovered => "not_covered",
            RejectReason::InsufficientBlocks => "insufficient_blocks",
            RejectReason::AdjacentMissing => "adjacent_missing",
            RejectReason::OverBudget => "over_budget",
        }
    }
}

static REJECTS: [AtomicU64; 5] = [const { AtomicU64::new(0) }; 5];

/// Lifetime intake rejects in this process by reason, for `/metrics`.
pub fn rejects_by_reason() -> Vec<(&'static str, u64)> {
    RejectReason::ALL
        .iter()
        .map(|r| (r.label(), REJECTS[*r as usize].load(Ordering::Relaxed)))
        .collect()
}

fn count_reject(reason: Option<RejectReason>) {
    if let Some(reason) = reason {
        REJECTS[reason as usize].fetch_add(1, Ordering::Relaxed);
    }
}

/// Decide the verdict. `missing_by_volume` maps a volume index to
/// the damage (blocks and encoded bytes, summed per article) of its articles
/// every server lacks.
pub fn assess(
    layout: &Layout,
    counts: &Counts,
    missing_by_volume: &BTreeMap<usize, Damage>,
    target_run: u64,
    stream: &StreamSettings,
) -> Verdict {
    assess_reason(layout, counts, missing_by_volume, target_run, stream).0
}

/// [`assess`] plus the reason when the verdict is a reject.
pub fn assess_reason(
    layout: &Layout,
    counts: &Counts,
    missing_by_volume: &BTreeMap<usize, Damage>,
    target_run: u64,
    stream: &StreamSettings,
) -> (Verdict, Option<RejectReason>) {
    let unknown_over = counts.unknown * 100 > counts.articles() * UNKNOWN_LIMIT_PERCENT;
    if counts.data_missing == 0 {
        let verdict = if unknown_over {
            Verdict::Inconclusive
        } else {
            Verdict::Complete
        };
        return (verdict, None);
    }
    let missing = counts.data_missing;
    let fail = |reason: RejectReason, why: &str, recoverable: u64| {
        (
            Verdict::Unrecoverable {
                message: format!("{missing} articles missing, {recoverable} recoverable ({why})"),
            },
            Some(reason),
        )
    };
    let Some(par) = &layout.parity else {
        return fail(RejectReason::NoPar2, "no PAR2 set", 0);
    };

    // Recovery blocks still on the server: the set's usable blocks, scaled by
    // the share of its articles that answered Present.
    let present = counts
        .recovery_total
        .saturating_sub(counts.recovery_missing);
    let capacity = (par.usable_recovery as u64)
        .saturating_mul(present)
        .checked_div(counts.recovery_total)
        .unwrap_or(0);

    let block = par.block_size.max(1);
    let mut damage = Damage {
        target_run,
        ..Damage::default()
    };
    for (&volume, volume_damage) in missing_by_volume {
        if !covered(layout, volume) {
            return fail(
                RejectReason::NotCovered,
                "the PAR2 set does not cover the damaged volume",
                0,
            );
        }
        damage.blocks = damage.blocks.saturating_add(volume_damage.blocks);
        damage.bytes = damage.bytes.saturating_add(volume_damage.bytes);
    }
    if damage.blocks > capacity {
        return fail(
            RejectReason::InsufficientBlocks,
            "more damage than recovery blocks",
            capacity,
        );
    }
    // A set over the in-memory cap is repaired by streaming, whose memory
    // is bounded by `StreamSettings`. `plan_repair` is the one rule, applied
    // by `repair_streamed` to the same input.
    if repair_set_exceeds(
        layout.volumes.iter().map(|v| v.length),
        stream.in_memory_cap,
    ) {
        let largest = par
            .volumes
            .iter()
            .map(|v| v.segments.iter().map(|s| s.encoded_bytes).sum::<u64>())
            .max()
            .unwrap_or(0);
        // `plan_repair` also refuses a run of adjacent missing articles around
        // the repair target, which has no neighbour extents to write back.
        if !damage.target_run_solvable() {
            return fail(
                RejectReason::AdjacentMissing,
                "adjacent articles are missing around the repair target, which repair cannot rebuild",
                0,
            );
        }
        if stream
            .plan_repair(block, damage, par.usable_recovery, largest)
            .is_none()
        {
            return fail(
                RejectReason::OverBudget,
                "damage exceeds the streamed repair budget",
                0,
            );
        }
    }
    (
        Verdict::Degraded {
            missing,
            recoverable: missing,
        },
        None,
    )
}

static ARTICLES_STATTED: AtomicU64 = AtomicU64::new(0);

/// Lifetime count of articles STAT-checked by completeness checks (intake and
/// backfill) in this process, for `/metrics`.
pub fn articles_checked() -> u64 {
    ARTICLES_STATTED.load(Ordering::Relaxed)
}

async fn stat<S: ByteSource>(source: &S, id: &MessageId, class: FetchClass) -> Presence {
    let presence = with_class(class, source.exists(id)).await;
    ARTICLES_STATTED.fetch_add(1, Ordering::Relaxed);
    presence
}

/// How much of a release a check STATs.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Mode {
    /// Every article. Intake always uses this.
    Full,
    /// The first and last article of each volume plus every `stride`-th one.
    /// Escalates to a full check when any sampled data article is missing or
    /// the release has no PAR2 set.
    Sampled { stride: usize },
}

/// A work item: (id, volume index or None for recovery, encoded bytes).
type Work = (MessageId, Option<usize>, u64);

/// Whether position `i` of `len` is in the sample: first, last, or every
/// `stride`-th.
fn in_sample(i: usize, len: usize, stride: usize) -> bool {
    i == 0 || i + 1 == len || i.is_multiple_of(stride.max(1))
}

/// The release's articles, deduplicated, data first. The `bool` marks the
/// data articles a sampled check STATs; `stride` only affects that mark.
fn build_work(layout: &Layout, stride: usize) -> Vec<(Work, bool)> {
    let mut work: Vec<(Work, bool)> = Vec::new();
    let mut seen = BTreeSet::new();
    for &volume in &used_volumes(layout) {
        let segments = &layout.volumes[volume].segments;
        for (i, segment) in segments.iter().enumerate() {
            if seen.insert(segment.message_id.clone()) {
                work.push((
                    (
                        MessageId::new(segment.message_id.clone()),
                        Some(volume),
                        segment.encoded_bytes,
                    ),
                    in_sample(i, segments.len(), stride),
                ));
            }
        }
    }
    if let Some(par) = &layout.parity {
        for volume in std::iter::once(&par.index).chain(par.volumes.iter()) {
            for segment in &volume.segments {
                if seen.insert(segment.message_id.clone()) {
                    work.push(((MessageId::new(segment.message_id.clone()), None, 0), false));
                }
            }
        }
    }
    work
}

async fn stat_budgeted<S: ByteSource>(
    source: &S,
    id: &MessageId,
    budget: Option<&Semaphore>,
    class: FetchClass,
) -> Presence {
    // The permit is held across the STAT, so every release sharing the budget
    // draws on one in-flight limit.
    let _permit = match budget {
        Some(budget) => budget.acquire().await.ok(),
        None => None,
    };
    stat(source, id, class).await
}

async fn stat_all<S: ByteSource>(
    source: &S,
    ids: &[&MessageId],
    window: usize,
    budget: Option<&Semaphore>,
    class: FetchClass,
    progress: Option<&Progress<'_>>,
) -> Vec<Presence> {
    let window = window.max(1);
    let total = ids.len();
    let mut in_flight = FuturesOrdered::new();
    let mut answers = Vec::with_capacity(ids.len());
    for id in ids {
        in_flight.push_back(stat_budgeted(source, id, budget, class));
        if in_flight.len() >= window
            && let Some(answer) = in_flight.next().await
        {
            answers.push(answer);
            if let Some(progress) = progress {
                progress(answers.len(), total);
            }
        }
    }
    while let Some(answer) = in_flight.next().await {
        answers.push(answer);
        if let Some(progress) = progress {
            progress(answers.len(), total);
        }
    }
    answers
}

fn tally(work: &[&Work], answers: &[Presence], layout: &Layout, stream: &StreamSettings) -> Report {
    let mut counts = Counts::default();
    let mut first_missing = None;
    let block = layout.parity.as_ref().map_or(1, |par| par.block_size);
    let mut missing_by_volume: BTreeMap<usize, Damage> = BTreeMap::new();
    // The run of missing articles that holds `first_missing`, the repair target.
    let mut target_run = 0u64;
    let mut target_tail: Option<(usize, usize)> = None;
    for ((id, volume, encoded), answer) in work.iter().map(|w| &**w).zip(answers) {
        match volume {
            Some(_) => counts.data_total += 1,
            None => counts.recovery_total += 1,
        }
        match answer {
            Presence::Present => {}
            Presence::Unknown(_) => counts.unknown += 1,
            Presence::Missing { .. } => match volume {
                Some(volume) => {
                    counts.data_missing += 1;
                    let at = layout.volumes[*volume]
                        .segments
                        .iter()
                        .position(|segment| segment.message_id == id.as_str());
                    if first_missing.is_none() {
                        first_missing = at.map(|segment| (*volume, segment));
                        if let Some(at) = at {
                            target_run = 1;
                            target_tail = Some((*volume, at));
                        }
                    } else if let (Some(at), Some((tv, tp))) = (at, target_tail)
                        && tv == *volume
                        && tp + 1 == at
                    {
                        target_run += 1;
                        target_tail = Some((tv, at));
                    }
                    let entry = missing_by_volume.entry(*volume).or_default();
                    // Per article, as `repair_streamed` measures it.
                    entry.add(block, 1, *encoded);
                }
                None => counts.recovery_missing += 1,
            },
        }
    }
    let (verdict, reject) = assess_reason(layout, &counts, &missing_by_volume, target_run, stream);
    Report {
        counts,
        verdict,
        sampled: false,
        first_missing,
        reject,
    }
}

/// STAT every data and recovery article of the release with up to
/// `concurrency` in flight, at the intake class (a guaranteed share of the
/// slots, never the urgent reserve), and return the verdict.
pub async fn check_release<S: ByteSource>(
    source: &S,
    layout: &Layout,
    concurrency: usize,
) -> Report {
    check_release_intake(source, layout, concurrency, None).await
}

/// Called after each answered STAT with (articles checked, articles in the
/// pass). The caller decides how often to act on it.
pub type Progress<'a> = dyn Fn(usize, usize) + Send + Sync + 'a;

/// Every `INTAKE_SAMPLE_STRIDE`-th data article is STATted first at intake.
pub const INTAKE_SAMPLE_STRIDE: usize = 20;

/// The full intake check: every article at [`FetchClass::Intake`], so a job a
/// client is waiting on keeps a guaranteed share of the connections even
/// while read-ahead is queued (WI-4521). `progress` reports each answer.
pub async fn check_release_intake<S: ByteSource>(
    source: &S,
    layout: &Layout,
    concurrency: usize,
    progress: Option<&Progress<'_>>,
) -> Report {
    let report = run_check(
        source,
        layout,
        concurrency,
        Mode::Full,
        None,
        FetchClass::Intake,
        progress,
        &StreamSettings::default(),
    )
    .await;
    count_reject(report.reject);
    report
}

/// The check a SAB job runs at intake (WI-4523): at the intake class, a
/// release with a PAR2 set is sampled first and checked in full only if a
/// sampled data article is missing (about 20x cheaper); one without a PAR2 set
/// is always checked in full. `progress` reports each answer.
pub async fn check_intake<S: ByteSource>(
    source: &S,
    layout: &Layout,
    concurrency: usize,
    progress: Option<&Progress<'_>>,
) -> Report {
    check_intake_for(
        source,
        layout,
        concurrency,
        progress,
        &StreamSettings::default(),
    )
    .await
}

/// [`check_intake`] judging damage against the engine's configured
/// streamed-repair budget (`Engine::stream_settings`).
pub async fn check_intake_for<S: ByteSource>(
    source: &S,
    layout: &Layout,
    concurrency: usize,
    progress: Option<&Progress<'_>>,
    stream: &StreamSettings,
) -> Report {
    let report = run_check(
        source,
        layout,
        concurrency,
        Mode::Sampled {
            stride: INTAKE_SAMPLE_STRIDE,
        },
        None,
        FetchClass::Intake,
        progress,
        stream,
    )
    .await;
    count_reject(report.reject);
    report
}

/// [`check_release`] with a choice of [`Mode`]. A sampled check that finds
/// nothing missing reports `Complete` over the sampled articles only (its
/// counts are the sample's); any missing sampled article, or a release with
/// no PAR2 set, makes it run the full check instead.
pub async fn check_release_mode<S: ByteSource>(
    source: &S,
    layout: &Layout,
    concurrency: usize,
    mode: Mode,
) -> Report {
    check_release_budgeted(source, layout, concurrency, mode, None).await
}

/// [`check_release_mode`] where every STAT also takes a permit from `budget`,
/// so several releases checked at once share one in-flight limit.
pub async fn check_release_budgeted<S: ByteSource>(
    source: &S,
    layout: &Layout,
    concurrency: usize,
    mode: Mode,
    budget: Option<&Semaphore>,
) -> Report {
    run_check(
        source,
        layout,
        concurrency,
        mode,
        budget,
        FetchClass::Background,
        None,
        &StreamSettings::default(),
    )
    .await
}

#[allow(clippy::too_many_arguments)]
async fn run_check<S: ByteSource>(
    source: &S,
    layout: &Layout,
    concurrency: usize,
    mode: Mode,
    budget: Option<&Semaphore>,
    class: FetchClass,
    progress: Option<&Progress<'_>>,
    stream: &StreamSettings,
) -> Report {
    let stride = match mode {
        Mode::Sampled { stride } => stride,
        Mode::Full => 1,
    };
    let work = build_work(layout, stride);
    if matches!(mode, Mode::Sampled { .. }) && layout.parity.is_some() {
        let picked: Vec<&Work> = work.iter().filter(|(_, m)| *m).map(|(w, _)| w).collect();
        let ids: Vec<&MessageId> = picked.iter().map(|w| &w.0).collect();
        let answers = stat_all(source, &ids, concurrency, budget, class, progress).await;
        let mut report = tally(&picked, &answers, layout, stream);
        // A clean sample passes for a release of any size; a sampled miss
        // falls through to the full check below, and `assess` rules on the
        // damage it finds.
        if report.counts.data_missing == 0 {
            report.sampled = true;
            return report;
        }
    }
    let all: Vec<&Work> = work.iter().map(|(w, _)| w).collect();
    let ids: Vec<&MessageId> = all.iter().map(|w| &w.0).collect();
    let answers = stat_all(source, &ids, concurrency, budget, class, progress).await;
    tally(&all, &answers, layout, stream)
}
