//! The completeness check at intake (WI-4506): STAT every article of every
//! member before a job is reported Completed, and decide whether what is
//! missing can be recovered from the release's PAR2 set.
//!
//! The decision is a pure function of the layout and the STAT answers
//! ([`assess`]); [`check_release`] gathers the answers. Nothing here changes
//! repair behaviour: it asks the same questions repair will ask later (is the
//! volume covered by name or unique length, does the set fit
//! `REPAIR_MAX_BYTES`, are there enough recovery blocks) and answers them up
//! front.

use std::collections::{BTreeMap, BTreeSet};

use futures_util::StreamExt;
use futures_util::stream::FuturesOrdered;
use nzbvfs_article::priority::{FetchClass, with_class};

use crate::layout::Layout;
use crate::recovery::REPAIR_MAX_BYTES;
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

/// Whether the PAR2 set can place this volume: by name, or by a length no
/// other volume shares. A length several files share is settled by the 16 KiB
/// hash at repair time; that needs the volume's bytes, so it is allowed here
/// rather than guessed against.
fn covered(layout: &Layout, volume: usize, used: &BTreeSet<usize>) -> bool {
    let Some(par) = &layout.parity else {
        return false;
    };
    let target = &layout.volumes[volume];
    if par
        .files
        .iter()
        .any(|file| base_name(&file.name) == base_name(&target.name))
    {
        return true;
    }
    par.files.iter().any(|file| file.size == target.length)
        && used
            .iter()
            .filter(|&&other| layout.volumes[other].length == target.length)
            .count()
            >= 1
}

/// Decide the verdict. `missing_by_volume` maps a volume index to the number
/// of its articles every server lacks; `missing_encoded_bytes` is the same
/// articles' encoded sizes, summed per volume.
pub fn assess(
    layout: &Layout,
    counts: &Counts,
    missing_by_volume: &BTreeMap<usize, (u64, u64)>,
) -> Verdict {
    let unknown_over = counts.unknown * 100 > counts.articles() * UNKNOWN_LIMIT_PERCENT;
    if counts.data_missing == 0 {
        return if unknown_over {
            Verdict::Inconclusive
        } else {
            Verdict::Complete
        };
    }
    let missing = counts.data_missing;
    let fail = |why: &str, recoverable: u64| Verdict::Unrecoverable {
        message: format!("{missing} articles missing, {recoverable} recoverable ({why})"),
    };
    let Some(par) = &layout.parity else {
        return fail("no PAR2 set", 0);
    };
    let used = used_volumes(layout);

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
    let mut needed = 0u64;
    for (&volume, &(articles, encoded)) in missing_by_volume {
        if !covered(layout, volume, &used) {
            return fail("the PAR2 set does not cover the damaged volume", 0);
        }
        // Each missing article spans its bytes in blocks, plus one for a
        // block that straddles its edge.
        needed = needed.saturating_add(encoded.div_ceil(block).saturating_add(articles));
    }
    if needed > capacity {
        return fail("more damage than recovery blocks", capacity);
    }
    let total_bytes: u64 = used.iter().map(|&v| layout.volumes[v].length).sum();
    if total_bytes > REPAIR_MAX_BYTES {
        return fail("repair would exceed the repair size limit", 0);
    }
    Verdict::Degraded {
        missing,
        recoverable: missing,
    }
}

async fn stat<S: ByteSource>(source: &S, id: &MessageId) -> Presence {
    with_class(FetchClass::Readahead, source.exists(id)).await
}

/// STAT every data and recovery article of the release with up to
/// `concurrency` in flight, at the read-ahead class so playback is never
/// queued behind it, and return the verdict.
pub async fn check_release<S: ByteSource>(
    source: &S,
    layout: &Layout,
    concurrency: usize,
) -> Report {
    let used = used_volumes(layout);
    // (id, volume index or None for recovery, encoded bytes)
    let mut work: Vec<(MessageId, Option<usize>, u64)> = Vec::new();
    let mut seen = BTreeSet::new();
    for &volume in &used {
        for segment in &layout.volumes[volume].segments {
            if seen.insert(segment.message_id.clone()) {
                work.push((
                    MessageId::new(segment.message_id.clone()),
                    Some(volume),
                    segment.encoded_bytes,
                ));
            }
        }
    }
    if let Some(par) = &layout.parity {
        for volume in std::iter::once(&par.index).chain(par.volumes.iter()) {
            for segment in &volume.segments {
                if seen.insert(segment.message_id.clone()) {
                    work.push((MessageId::new(segment.message_id.clone()), None, 0));
                }
            }
        }
    }

    let window = concurrency.max(1);
    let mut in_flight = FuturesOrdered::new();
    let mut answers: Vec<Presence> = Vec::with_capacity(work.len());
    for (id, _, _) in &work {
        in_flight.push_back(stat(source, id));
        if in_flight.len() >= window
            && let Some(answer) = in_flight.next().await
        {
            answers.push(answer);
        }
    }
    while let Some(answer) = in_flight.next().await {
        answers.push(answer);
    }

    let mut counts = Counts::default();
    let mut missing_by_volume: BTreeMap<usize, (u64, u64)> = BTreeMap::new();
    for ((_, volume, encoded), answer) in work.iter().zip(&answers) {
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
                    let entry = missing_by_volume.entry(*volume).or_default();
                    entry.0 += 1;
                    entry.1 += encoded;
                }
                None => counts.recovery_missing += 1,
            },
        }
    }
    let verdict = assess(layout, &counts, &missing_by_volume);
    Report { counts, verdict }
}
