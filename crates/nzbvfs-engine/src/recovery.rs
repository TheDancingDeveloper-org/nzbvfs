//! PAR2 recovery-set discovery, and the session that repairs a volume in
//! place when an article is missing or corrupt.
//!
//! The unit of repair is the posted volume, not the member: PAR2 covers the
//! bytes a poster uploaded, so a RAR member's bytes are repaired by repairing
//! the RAR volume that holds them.
//!
//! Discovery runs at open and is best-effort. It fetches the index file (a few
//! kilobytes, capped) and enough of each recovery volume to say how many whole
//! recovery slices exist. A release with no PAR2 set, or one whose index cannot
//! be read, opens exactly as it did before this module existed.

use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicBool, AtomicU8, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use atlas::parity::{self, Par2Inspection};
use bytes::Bytes;
use nzbvfs_article::{
    ArticleError, Decoded, MessageId, RepairBudget, RepairCounters, RepairSink, SizeHint, YencMeta,
    repair_blocks,
};
use nzbvfs_nzb::{Nzb, NzbFile};
use serde::{Deserialize, Serialize};

use crate::classify;
use crate::error::{OpenError, ReadError};
use crate::layout::{SegmentRef, VolumeLayout};
use crate::source::ByteSource;

/// How much of the PAR2 index is read at open. An index is file descriptions
/// and slice hashes; a few hundred kilobytes covers a large set.
pub const INDEX_SCAN_CAP: u64 = 8 * 1024 * 1024;
/// How much recovery data is inspected at open, across volumes. Recovery
/// volumes are read on demand at repair time; this only answers "how much
/// parity does this set have".
pub const RECOVERY_SCAN_CAP: u64 = 256 * 1024 * 1024;
/// The most source data one repair may hold in memory. Past it the read fails
/// as it did before repair existed, and the title is counted `too_large`.
pub const REPAIR_MAX_BYTES: u64 = 512 * 1024 * 1024;

/// Whether a release whose data volumes have these lengths needs more than
/// `REPAIR_MAX_BYTES` to repair. `repair_locked` loads every volume of the
/// release, read by a member or not, so callers pass all of them. This is the
/// one size rule: intake completeness and repair both use it.
pub fn repair_set_exceeds_cap(lengths: impl IntoIterator<Item = u64>) -> bool {
    lengths.into_iter().fold(0u64, u64::saturating_add) > REPAIR_MAX_BYTES
}
/// The most recovery data one repair may hold, counting the volumes it keeps
/// and the slices it hands to the arithmetic. The session drops the cached
/// volumes when the repair finishes, so this bounds a repair, not a release's
/// whole lifetime.
pub const RECOVERY_TOTAL_CAP: u64 = 256 * 1024 * 1024;

/// What the layout remembers about a release's PAR2 set, so a reopen needs no
/// NNTP and no re-inspection.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ParityLayout {
    pub set_id: [u8; 16],
    pub block_size: u64,
    pub usable_recovery: usize,
    pub index: VolumeLayout,
    pub volumes: Vec<VolumeLayout>,
    /// File name and size, in the Main packet's recovery-set order: that order
    /// is what turns a file offset into a global slice index.
    pub files: Vec<ParityFileLayout>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ParityFileLayout {
    pub name: String,
    pub size: u64,
    pub first_slice: u64,
    pub slices: u64,
    /// MD5 of the file's first 16 KiB, from its FileDesc packet. All zeros
    /// for a layout stored before this was recorded: unknown, never matched.
    #[serde(default)]
    pub md5_16k: [u8; 16],
}

impl ParityLayout {
    /// The report the item asks for: how much parity a title actually has.
    pub fn usable_recovery(&self) -> usize {
        self.usable_recovery
    }

    pub fn total_slices(&self) -> u64 {
        self.files.iter().map(|file| file.slices).sum()
    }
}

/// One opened volume, as the repair session sees it.
#[derive(Clone, Debug)]
struct VolumeDescriptor {
    name: String,
    length: u64,
    segments: Vec<SegmentRef>,
}

/// Why a repair did not produce the article.
#[derive(Debug)]
pub enum RepairFailure {
    /// No PAR2 file in the set describes this volume.
    NotCovered,
    /// The missing article's byte window could not be established.
    Geometry(String),
    /// The hourly block budget refused this repair.
    Budget,
    /// The set needs more source bytes than `REPAIR_MAX_BYTES`.
    TooLarge,
    /// Another repair is already running for this session.
    Busy,
    /// The parity arithmetic or the input fetch failed.
    Repair(String),
    /// The recovered bytes did not match the PAR2 checksums, or the set has
    /// nothing to check them against. They are never served.
    Unverified(String),
}

impl std::fmt::Display for RepairFailure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            RepairFailure::NotCovered => write!(f, "the PAR2 set does not cover this volume"),
            RepairFailure::Geometry(detail) => write!(f, "repair geometry: {detail}"),
            RepairFailure::Budget => write!(f, "repair budget for this title is spent"),
            RepairFailure::TooLarge => write!(f, "the recovery set needs more memory than allowed"),
            RepairFailure::Busy => write!(f, "another repair is running for this title"),
            RepairFailure::Repair(detail) => write!(f, "repair failed: {detail}"),
            RepairFailure::Unverified(detail) => {
                write!(f, "recovered data failed verification: {detail}")
            }
        }
    }
}

/// One repaired article, plus what the session wants recorded about the work.
pub struct RepairOutcome {
    pub decoded: Decoded,
    pub blocks: usize,
}

/// The repair state of one title. It is independent of the process-wide
/// counters: one title can be `Failed` while another is `Repaired`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RepairState {
    Healthy,
    Degraded,
    Repairing,
    Repaired,
    Failed,
}

impl RepairState {
    fn as_u8(self) -> u8 {
        match self {
            RepairState::Healthy => 0,
            RepairState::Degraded => 1,
            RepairState::Repairing => 2,
            RepairState::Repaired => 3,
            RepairState::Failed => 4,
        }
    }

    fn from_u8(value: u8) -> Self {
        match value {
            1 => RepairState::Degraded,
            2 => RepairState::Repairing,
            3 => RepairState::Repaired,
            4 => RepairState::Failed,
            _ => RepairState::Healthy,
        }
    }
}

/// The atomic cell a release and its repair sessions share.
#[derive(Debug, Default)]
pub struct RepairStatus(AtomicU8);

impl RepairStatus {
    pub fn get(&self) -> RepairState {
        RepairState::from_u8(self.0.load(Ordering::Relaxed))
    }

    pub fn set(&self, state: RepairState) {
        self.0.store(state.as_u8(), Ordering::Relaxed);
    }
}

pub struct RepairSession<S: ByteSource> {
    source: Arc<S>,
    layout: ParityLayout,
    descriptors: Vec<VolumeDescriptor>,
    budget: Arc<RepairBudget>,
    counters: Arc<RepairCounters>,
    status: Arc<RepairStatus>,
    sink: Arc<dyn RepairSink>,
    deadline: Duration,
    busy: AtomicBool,
    /// Woken whenever a repair finishes, so a read that found the session
    /// busy can wait instead of failing.
    idle: tokio::sync::Notify,
    /// The release's name, the `release=` key on the repair log lines.
    release: String,
    /// `(volume, segment)` pairs whose successful repair has already been
    /// logged at info. A damaged title re-read logs each repair at most once.
    repaired_logged: Mutex<HashSet<(String, usize)>>,
}

impl<S: ByteSource> RepairSession<S> {
    /// Resolve once no repair is running. The caller bounds the wait.
    pub async fn wait_idle(&self) {
        loop {
            let notified = self.idle.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if !self.busy.load(Ordering::Acquire) {
                return;
            }
            notified.await;
        }
    }

    pub fn deadline(&self) -> Duration {
        self.deadline
    }

    pub fn counters(&self) -> &Arc<RepairCounters> {
        &self.counters
    }

    pub fn usable_recovery(&self) -> usize {
        self.layout.usable_recovery
    }

    /// True the first time a repair of `(volume, seg_index)` succeeds on this
    /// session; false for every later one, so its info line is logged once.
    fn first_repair_log(&self, volume: &str, seg_index: usize) -> bool {
        match self.repaired_logged.lock() {
            Ok(mut seen) => seen.insert((volume.to_string(), seg_index)),
            // A poisoned set only costs a repeated info line; never panic here.
            Err(_) => false,
        }
    }
}

fn base_name(name: &str) -> &str {
    name.rsplit('/').next().unwrap_or(name)
}

/// Coalesce sorted article spans so a slice that straddles an article
/// boundary still counts as covered.
fn merge_spans(spans: &[(u64, u64)]) -> Vec<(u64, u64)> {
    let mut merged: Vec<(u64, u64)> = Vec::new();
    for &(from, to) in spans {
        match merged.last_mut() {
            Some(last) if from <= last.1 => last.1 = last.1.max(to),
            _ => merged.push((from, to)),
        }
    }
    merged
}

fn covered(merged: &[(u64, u64)], start: u64, end: u64) -> bool {
    merged.iter().any(|(from, to)| *from <= start && *to >= end)
}

/// Discover a release's PAR2 set from the NZB.
///
/// `None` when there is no usable set: no PAR2 files, an index that cannot be
/// fetched, a truncated index, or no declared block size.
pub(crate) async fn discover<S: ByteSource>(source: Arc<S>, nzb: &Nzb) -> Option<ParityLayout> {
    let analysis = classify::analyse(nzb);
    let mut index: Option<(VolumeLayout, &NzbFile)> = None;
    let mut volumes: Vec<VolumeLayout> = Vec::new();
    for &file_index in &analysis.par2 {
        let Some(file) = nzb.files.get(file_index) else {
            continue;
        };
        let name = classify::subject_name(&file.subject);
        let Some(parsed) = parity::par2_name(&name) else {
            continue;
        };
        let segments: Vec<SegmentRef> = file
            .segments
            .iter()
            .map(|segment| SegmentRef {
                message_id: segment.message_id.as_str().to_string(),
                number: segment.number,
                encoded_bytes: segment.bytes,
            })
            .collect();
        if segments.is_empty() {
            continue;
        }
        let layout = VolumeLayout {
            name: name.clone(),
            length: 0,
            segments,
        };
        if parsed.is_index && index.is_none() {
            index = Some((layout, file));
        } else if parsed.block_count.is_some() {
            volumes.push(layout);
        }
    }
    let (mut index_layout, _) = index?;
    let bytes = fetch_volume(source.as_ref(), &index_layout, INDEX_SCAN_CAP)
        .await
        .ok()?;
    let inspection = parity::inspect(&bytes);
    let main = inspection
        .main
        .iter()
        .find(|main| main.slice_size > 0 && !main.truncated)?;
    let set_id = main.set_id;
    let block_size = main.slice_size;
    // The Main packet's recovery_set order is what numbers the slices; the
    // inventory's own order is a hash map and must not be used for this.
    let by_id: HashMap<[u8; 16], (String, u64, [u8; 16])> = inspection
        .files
        .iter()
        .filter(|file| file.set_id == set_id)
        .map(|file| (file.file_id, (file.name.clone(), file.length, file.md5_16k)))
        .collect();
    let mut files = Vec::with_capacity(main.recovery_set.len());
    let mut next_slice = 0u64;
    for file_id in &main.recovery_set {
        let Some((name, size, md5_16k)) = by_id.get(file_id) else {
            // A Main that names a file without its FileDesc is not repairable.
            return None;
        };
        let slices = size.div_ceil(block_size);
        files.push(ParityFileLayout {
            name: name.clone(),
            size: *size,
            first_slice: next_slice,
            slices,
            md5_16k: *md5_16k,
        });
        next_slice = next_slice.saturating_add(slices);
    }
    if files.is_empty() || next_slice == 0 {
        return None;
    }
    // How much parity is whole in the bytes actually inspected. Volumes past
    // the cap are not counted; they are also not claimed usable.
    let mut inspections: Vec<Par2Inspection> = Vec::new();
    let mut scanned = 0u64;
    for volume in &mut volumes {
        let room = RECOVERY_SCAN_CAP.saturating_sub(scanned);
        if room == 0 {
            break;
        }
        let Ok(bytes) = fetch_volume(source.as_ref(), volume, room).await else {
            continue;
        };
        scanned = scanned.saturating_add(bytes.len() as u64);
        let inspection = parity::inspect(&bytes);
        if inspection.format.is_none() {
            continue;
        }
        volume.length = bytes.len() as u64;
        inspections.push(inspection);
    }
    let usable_recovery = parity::usable_recovery(&inspections, &set_id);
    index_layout.length = bytes.len() as u64;
    Some(ParityLayout {
        set_id,
        block_size,
        usable_recovery,
        index: index_layout,
        volumes,
        files,
    })
}

/// Fetch a published volume whole, refusing one longer than `cap`.
async fn fetch_volume<S: ByteSource>(
    source: &S,
    layout: &VolumeLayout,
    cap: u64,
) -> Result<Vec<u8>, String> {
    // Refuse before downloading: the encoded size bounds the decoded size, so
    // a volume over the cap must not be pulled into memory to find that out.
    let encoded: u64 = layout.segments.iter().fold(0u64, |total, segment| {
        total.saturating_add(segment.encoded_bytes)
    });
    if encoded > cap {
        return Err(format!(
            "{:?} encodes {encoded} bytes, over the {cap}-byte scan cap",
            layout.name
        ));
    }
    let mut spans = Vec::with_capacity(layout.segments.len());
    let mut length = layout.length;
    for (index, segment) in layout.segments.iter().enumerate() {
        let id = MessageId::parse(&segment.message_id)
            .map_err(|error| format!("stored message-id {:?}: {error}", segment.message_id))?;
        let decoded = source
            .fetch(&id, SizeHint::encoded(segment.encoded_bytes))
            .await
            .map_err(|error| format!("fetch {index} of {:?}: {error}", layout.name))?;
        if decoded.end <= decoded.begin
            || decoded.data.len() as u64 != decoded.end.saturating_sub(decoded.begin)
        {
            return Err(format!(
                "{:?} article {index} carries {} bytes for extent {}..{}",
                layout.name,
                decoded.data.len(),
                decoded.begin,
                decoded.end
            ));
        }
        length = length.max(decoded.end);
        spans.push(decoded);
    }
    if length > cap {
        return Err(format!(
            "{:?} is {length} bytes, over the {cap}-byte scan cap",
            layout.name
        ));
    }
    let mut out =
        vec![0u8; usize::try_from(length).map_err(|_| "volume does not fit usize".to_string())?];
    for decoded in spans {
        let begin =
            usize::try_from(decoded.begin).map_err(|_| "extent does not fit usize".to_string())?;
        let end =
            usize::try_from(decoded.end).map_err(|_| "extent does not fit usize".to_string())?;
        out.get_mut(begin..end)
            .ok_or_else(|| "article extent runs past the volume".to_string())?
            .copy_from_slice(&decoded.data);
    }
    Ok(out)
}

impl<S: ByteSource> RepairSession<S> {
    /// Repair the article at `seg_index` of the volume called `volume`.
    ///
    /// Runs to completion; the caller bounds it with `deadline()`. On success
    /// the article is written through the sink as well, so a read that timed
    /// out is served from the cache when the task lands.
    pub async fn repair(
        self: Arc<Self>,
        volume: String,
        seg_index: usize,
        cause: String,
    ) -> Result<RepairOutcome, RepairFailure> {
        if self
            .busy
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
            .is_err()
        {
            return Err(RepairFailure::Busy);
        }
        /// Clears the busy flag even when the repair panics.
        struct Busy<'a>(&'a AtomicBool, &'a tokio::sync::Notify);
        impl Drop for Busy<'_> {
            fn drop(&mut self) {
                self.0.store(false, Ordering::Release);
                self.1.notify_waiters();
            }
        }
        let _busy = Busy(&self.busy, &self.idle);
        self.status.set(RepairState::Repairing);
        self.counters.attempt();
        log::debug!(
            "nzbvfs: repair attempt release={} volume={} segment={seg_index} cause={cause}",
            self.release,
            volume
        );
        let outcome = self.repair_locked(&volume, seg_index).await;
        match &outcome {
            Ok(done) if self.first_repair_log(&volume, seg_index) => log::info!(
                "nzbvfs: repair outcome release={} volume={} segment={seg_index} outcome=repaired blocks={}",
                self.release,
                volume,
                done.blocks
            ),
            Ok(done) => log::debug!(
                "nzbvfs: repair outcome release={} volume={} segment={seg_index} outcome=repaired blocks={}",
                self.release,
                volume,
                done.blocks
            ),
            Err(error) => log::warn!(
                "nzbvfs: repair outcome release={} volume={} segment={seg_index} outcome=failed reason={error:?} ({error}); the article failed with: {cause}",
                self.release,
                volume
            ),
        }
        match &outcome {
            Ok(outcome) => {
                self.counters
                    .succeed(outcome.blocks, outcome.decoded.data.len());
                self.status.set(RepairState::Repaired);
            }
            Err(_) => {
                self.counters.fail();
                self.status.set(RepairState::Failed);
            }
        }
        outcome
    }

    async fn repair_locked(
        &self,
        volume: &str,
        seg_index: usize,
    ) -> Result<RepairOutcome, RepairFailure> {
        let target = self
            .descriptors
            .iter()
            .find(|descriptor| descriptor.name == volume)
            .ok_or(RepairFailure::NotCovered)?;
        let resolved = self.resolve_files().await;
        let target_index = self
            .descriptors
            .iter()
            .position(|descriptor| descriptor.name == volume)
            .ok_or(RepairFailure::NotCovered)?;
        let plan = resolved
            .get(target_index)
            .copied()
            .flatten()
            .and_then(|file| self.layout.files.get(file))
            .ok_or(RepairFailure::NotCovered)?;
        if repair_set_exceeds_cap(self.descriptors.iter().map(|d| d.length)) {
            self.counters.too_large();
            return Err(RepairFailure::TooLarge);
        }
        // The missing article's window: the previous article's end and the
        // next article's start. A yEnc poster writes contiguous extents, so
        // the gap is exactly the article that could not be read.
        let begin = if seg_index == 0 {
            0
        } else {
            self.fetch_span(&target.segments[seg_index - 1]).await?.end
        };
        let end = match target.segments.get(seg_index + 1) {
            Some(segment) => self.fetch_span(segment).await?.begin,
            None => target.length,
        };
        if end <= begin || end > target.length {
            return Err(RepairFailure::Geometry(format!(
                "segment {seg_index} of {volume:?} covers {begin}..{end} of {}",
                target.length
            )));
        }
        // Assemble every other article of the set. A slice is present when
        // every byte of it was read; one failed article leaves its slices
        // absent, which is what recovery covers.
        let mut source_bytes: HashMap<String, Vec<u8>> = HashMap::new();
        let mut spans: HashMap<String, Vec<(u64, u64)>> = HashMap::new();
        for (descriptor_index, descriptor) in self.descriptors.iter().enumerate() {
            let Some(file) = resolved
                .get(descriptor_index)
                .copied()
                .flatten()
                .and_then(|file| self.layout.files.get(file))
            else {
                continue;
            };
            let length = usize::try_from(descriptor.length).map_err(|_| RepairFailure::TooLarge)?;
            let mut bytes = vec![0u8; length];
            let mut file_spans: Vec<(u64, u64)> = Vec::new();
            for (index, segment) in descriptor.segments.iter().enumerate() {
                if descriptor.name == target.name && index == seg_index {
                    continue;
                }
                let Ok(decoded) = self.fetch_decoded(segment).await else {
                    continue;
                };
                let from = usize::try_from(decoded.begin).map_err(|_| {
                    RepairFailure::Geometry("article extent does not fit usize".into())
                })?;
                let to = usize::try_from(decoded.end).map_err(|_| {
                    RepairFailure::Geometry("article extent does not fit usize".into())
                })?;
                if let Some(room) = bytes.get_mut(from..to) {
                    room.copy_from_slice(&decoded.data);
                    file_spans.push((decoded.begin, decoded.end));
                }
            }
            file_spans.sort_unstable();
            source_bytes.insert(file.name.clone(), bytes);
            spans.insert(file.name.clone(), file_spans);
        }
        // A slice is present when the articles that were read between them
        // cover it; an article boundary in the middle of a slice is normal,
        // because the poster's article size and the set's slice size are
        // independent.
        let merged: HashMap<String, Vec<(u64, u64)>> = spans
            .iter()
            .map(|(file, spans)| (file.clone(), merge_spans(spans)))
            .collect();
        let covers = |file: &str, block_start: u64, block_end: u64, length: u64| -> bool {
            let block_end = block_end.min(length);
            merged
                .get(file)
                .is_some_and(|spans| covered(spans, block_start, block_end))
        };
        // Slice numbers are set-wide: the file's first slice plus the local
        // index. `begin` and `end` are offsets inside this volume, which is
        // this file.
        let block_size_u64 = self.layout.block_size;
        let mut wanted = Vec::new();
        let first_local = begin / block_size_u64;
        let last_local = (end.saturating_sub(1)) / block_size_u64;
        for local in first_local..=last_local {
            let global = plan.first_slice.saturating_add(local);
            let block_start = local * block_size_u64;
            let block_end = block_start.saturating_add(block_size_u64);
            if !covers(&plan.name, block_start, block_end, plan.size) {
                wanted.push(
                    usize::try_from(global)
                        .map_err(|_| RepairFailure::Geometry("slice index overflow".into()))?,
                );
            }
        }
        if wanted.is_empty() {
            return Err(RepairFailure::Geometry(
                "the gap is already covered by fetched bytes".into(),
            ));
        }
        if !self.budget.try_take(wanted.len()) {
            self.counters.budget_denied();
            return Err(RepairFailure::Budget);
        }
        let total =
            usize::try_from(self.layout.total_slices()).map_err(|_| RepairFailure::TooLarge)?;
        let block_size =
            usize::try_from(self.layout.block_size).map_err(|_| RepairFailure::TooLarge)?;
        // Whole slices borrow the assembled file; the final slice of a file is
        // zero-padded to the block size, as PAR2 defines it, so it is owned.
        struct Borrowed {
            global: usize,
            file: usize,
            start: usize,
            stop: usize,
        }
        let mut borrowed: Vec<Borrowed> = Vec::new();
        let mut padded: Vec<(usize, Vec<u8>)> = Vec::new();
        for (file_index, file) in self.layout.files.iter().enumerate() {
            let Some(bytes) = source_bytes.get(&file.name) else {
                continue;
            };
            for local in 0..usize::try_from(file.slices).unwrap_or(0) {
                let start = local * block_size;
                let block_start = (local as u64) * self.layout.block_size;
                let block_end = block_start.saturating_add(self.layout.block_size);
                if !covers(&file.name, block_start, block_end, file.size) {
                    continue;
                }
                let stop = (start + block_size).min(bytes.len());
                let Some(slice) = bytes.get(start..stop) else {
                    continue;
                };
                let global = usize::try_from(file.first_slice)
                    .map_err(|_| RepairFailure::TooLarge)?
                    .saturating_add(local);
                if slice.len() == block_size {
                    borrowed.push(Borrowed {
                        global,
                        file: file_index,
                        start,
                        stop,
                    });
                } else {
                    let mut slice = slice.to_vec();
                    slice.resize(block_size, 0);
                    padded.push((global, slice));
                }
            }
        }
        let mut present: Vec<(usize, &[u8])> = Vec::with_capacity(borrowed.len() + padded.len());
        for slice in &borrowed {
            let Some(bytes) = source_bytes.get(&self.layout.files[slice.file].name) else {
                continue;
            };
            if let Some(data) = bytes.get(slice.start..slice.stop) {
                present.push((slice.global, data));
            }
        }
        for (global, data) in &padded {
            present.push((*global, data.as_slice()));
        }
        // Fetch only the recovery volumes needed to cover `wanted`.
        let recovery = self.recovery_slices(wanted.len()).await?;
        let recovery_view: Vec<(u32, &[u8])> = recovery
            .iter()
            .map(|(exponent, data)| (*exponent, data.as_slice()))
            .collect();
        let repaired = repair_blocks(
            usize::try_from(self.layout.block_size).map_err(|_| RepairFailure::TooLarge)?,
            total,
            &present,
            &recovery_view,
            &wanted,
        )
        .map_err(|error| RepairFailure::Repair(error.to_string()))?;
        let missing_in_file = (0..plan.slices)
            .filter(|local| {
                let start = local * block_size_u64;
                !covers(
                    &plan.name,
                    start,
                    start.saturating_add(block_size_u64),
                    plan.size,
                )
            })
            .count();
        self.verify_recovered(
            plan,
            &repaired,
            source_bytes.get(&plan.name),
            missing_in_file,
        )
        .await?;
        // Fill the gap from the reconstructed slices.
        let mut gap = vec![0u8; usize::try_from(end - begin).map_err(|_| RepairFailure::TooLarge)?];
        for (global, data) in &repaired {
            let local = (*global as u64).saturating_sub(plan.first_slice);
            let slice_start = local * block_size_u64;
            let slice_end = slice_start.saturating_add(block_size_u64);
            let from = slice_start.max(begin);
            let to = slice_end.min(end);
            if to <= from {
                continue;
            }
            let data_from = usize::try_from(from - slice_start).unwrap_or(0);
            let gap_from = usize::try_from(from - begin).unwrap_or(0);
            let count = usize::try_from(to - from).unwrap_or(0);
            if let (Some(src), Some(dst)) = (
                data.get(data_from..data_from.saturating_add(count)),
                gap.get_mut(gap_from..gap_from.saturating_add(count)),
            ) {
                dst.copy_from_slice(src);
            }
        }
        let id = MessageId::parse(&target.segments[seg_index].message_id)
            .map_err(|error| RepairFailure::Geometry(error.to_string()))?;
        let decoded = Decoded {
            begin,
            end,
            data: Bytes::from(gap),
            // Verified against the PAR2 checksums above; never reached otherwise.
            crc_ok: Some(true),
            meta: YencMeta::default(),
        };
        self.sink.store(&id, &decoded);
        Ok(RepairOutcome {
            decoded,
            blocks: wanted.len(),
        })
    }

    /// Check the reconstructed slices against what the PAR2 set recorded for
    /// the file, before any byte is served. Per-slice MD5 and CRC-32 (IFSC)
    /// when the set has them; otherwise the whole file's MD5 and 16 KiB hash,
    /// which needs every other slice of the file to be present. Anything else
    /// fails closed.
    async fn verify_recovered(
        &self,
        plan: &ParityFileLayout,
        repaired: &[(usize, Vec<u8>)],
        file_bytes: Option<&Vec<u8>>,
        missing_in_file: usize,
    ) -> Result<(), RepairFailure> {
        let bytes = fetch_volume(self.source.as_ref(), &self.layout.index, INDEX_SCAN_CAP)
            .await
            .map_err(|error| {
                RepairFailure::Unverified(format!("PAR2 index unreadable: {error}"))
            })?;
        let inspection = parity::inspect(&bytes);
        let desc = inspection
            .files
            .iter()
            .find(|file| {
                file.set_id == self.layout.set_id
                    && file.name == plan.name
                    && file.length == plan.size
                    && (plan.md5_16k == [0u8; 16] || file.md5_16k == plan.md5_16k)
            })
            .ok_or_else(|| {
                RepairFailure::Unverified("the PAR2 index no longer describes this file".into())
            })?;
        let slices = usize::try_from(plan.slices).unwrap_or(usize::MAX);
        let ifsc = inspection.ifsc.iter().find(|ifsc| {
            ifsc.set_id == self.layout.set_id
                && ifsc.file_id == desc.file_id
                && ifsc.slices.len() == slices
        });
        if let Some(ifsc) = ifsc {
            for (global, data) in repaired {
                let local = u64::try_from(*global)
                    .ok()
                    .and_then(|global| global.checked_sub(plan.first_slice))
                    .and_then(|local| usize::try_from(local).ok())
                    .ok_or_else(|| {
                        RepairFailure::Unverified("recovered slice outside the file".into())
                    })?;
                let (md5, crc) = ifsc.slices.get(local).copied().ok_or_else(|| {
                    RepairFailure::Unverified("recovered slice outside the file".into())
                })?;
                let (got_crc, got_md5) = par_rs::hasher::slice_checksums(data);
                if got_crc != crc || got_md5 != md5 {
                    return Err(RepairFailure::Unverified(format!(
                        "slice {local} of {:?} does not match its PAR2 checksum",
                        plan.name
                    )));
                }
            }
            return Ok(());
        }
        // No usable IFSC: assemble the whole file and compare its MD5s. Every
        // slice must be either read or recovered, or there is nothing to hash.
        let file_bytes = file_bytes
            .ok_or_else(|| RepairFailure::Unverified("no source bytes for the file".into()))?;
        let mut whole = file_bytes.clone();
        let block = usize::try_from(self.layout.block_size).map_err(|_| RepairFailure::TooLarge)?;
        for (global, data) in repaired {
            let local = usize::try_from(*global as u64 - plan.first_slice).unwrap_or(usize::MAX);
            let start = local.saturating_mul(block);
            let stop = start.saturating_add(block).min(whole.len());
            let Some(room) = whole.get_mut(start..stop) else {
                return Err(RepairFailure::Unverified(
                    "recovered slice outside the file".into(),
                ));
            };
            let count = room.len();
            room.copy_from_slice(&data[..count]);
        }
        // Any slice still missing makes the whole-file hash meaningless.
        if missing_in_file > repaired.len() {
            return Err(RepairFailure::Unverified(
                "the set has no per-slice checksums and other parts of the file are missing".into(),
            ));
        }
        if par_rs::hasher::md5_16k(&whole) != desc.md5_16k
            || par_rs::hasher::md5(&whole) != desc.md5
        {
            return Err(RepairFailure::Unverified(format!(
                "{:?} does not match its PAR2 file hash",
                plan.name
            )));
        }
        Ok(())
    }

    async fn recovery_slices(&self, need: usize) -> Result<Vec<(u32, Vec<u8>)>, RepairFailure> {
        let mut out = Vec::new();
        let mut held = 0u64;
        for volume in &self.layout.volumes {
            if out.len() >= need {
                break;
            }
            // Fail fast on the NZB's hint, then charge what was actually
            // decoded. A poster can understate `bytes`, so the hint alone
            // cannot be the bound.
            let stated = volume.segments.iter().fold(0u64, |total, segment| {
                total.saturating_add(segment.encoded_bytes)
            });
            if held.saturating_add(stated) > RECOVERY_TOTAL_CAP {
                self.counters.too_large();
                return Err(RepairFailure::TooLarge);
            }
            let bytes = fetch_volume(self.source.as_ref(), volume, RECOVERY_SCAN_CAP)
                .await
                .map_err(RepairFailure::Repair)?;
            let decoded = bytes.len() as u64;
            if held.saturating_add(decoded) > RECOVERY_TOTAL_CAP {
                self.counters.too_large();
                return Err(RepairFailure::TooLarge);
            }
            held = held.saturating_add(decoded);
            let inspection = parity::inspect(&bytes);
            for slice in &inspection.recovery {
                if slice.set_id != self.layout.set_id
                    || u64::try_from(slice.available).ok() != Some(slice.data_len)
                {
                    continue;
                }
                let begin = slice.data_offset;
                let end = begin.saturating_add(slice.data_len as usize);
                let Some(data) = bytes.get(begin..end) else {
                    continue;
                };
                out.push((slice.exponent, data.to_vec()));
            }
        }
        out.sort_by_key(|(exponent, _)| *exponent);
        out.dedup_by_key(|(exponent, _)| *exponent);
        if out.len() < need {
            return Err(RepairFailure::Repair(format!(
                "{} whole recovery slices where {need} are needed",
                out.len()
            )));
        }
        Ok(out)
    }

    /// For each descriptor, the index of the PAR2 file that describes it.
    ///
    /// A PAR2 set names its files as the poster's tool saw them, and the NZB
    /// names the same bytes however the uploader's subject did, so the names
    /// are only the first guess. What identifies a file is its length and the
    /// MD5 of its first 16 KiB, so a volume the names do not place is matched
    /// by length, and by the 16 KiB hash when several files share a length.
    async fn resolve_files(&self) -> Vec<Option<usize>> {
        let files = &self.layout.files;
        let mut resolved: Vec<Option<usize>> = self
            .descriptors
            .iter()
            .map(|descriptor| {
                files
                    .iter()
                    .position(|file| base_name(&file.name) == base_name(&descriptor.name))
            })
            .collect();
        // Counted once, after the name pass: how many unresolved descriptors
        // share each length. A length is only evidence of identity when no
        // other descriptor could claim the same PAR2 file.
        let unresolved_lengths: Vec<u64> = (0..self.descriptors.len())
            .filter(|&index| resolved[index].is_none())
            .map(|index| self.descriptors[index].length)
            .collect();
        for index in 0..self.descriptors.len() {
            if resolved[index].is_some() {
                continue;
            }
            let descriptor = &self.descriptors[index];
            let length = descriptor.length;
            let par2_with_length: Vec<usize> = files
                .iter()
                .enumerate()
                .filter(|(_, file)| file.size == length)
                .map(|(position, _)| position)
                .collect();
            let descriptors_with_length = unresolved_lengths
                .iter()
                .filter(|&&other| other == length)
                .count();
            let by_length = match par2_with_length.as_slice() {
                [only] if descriptors_with_length == 1 && !resolved.contains(&Some(*only)) => {
                    Some(*only)
                }
                _ => None,
            };
            let matched = if by_length.is_some() {
                by_length
            } else {
                // Ambiguous or colliding lengths: only the 16 KiB hash can
                // decide, and an all-zero stored hash means "unknown".
                let candidates: Vec<usize> = par2_with_length
                    .iter()
                    .copied()
                    .filter(|position| {
                        !resolved.contains(&Some(*position))
                            && files[*position].md5_16k != [0u8; 16]
                    })
                    .collect();
                if candidates.is_empty() {
                    None
                } else {
                    let head = self.head_hash(descriptor).await;
                    let mut matching = candidates
                        .iter()
                        .copied()
                        .filter(|&position| Some(files[position].md5_16k) == head);
                    match (matching.next(), matching.next()) {
                        (Some(one), None) => Some(one),
                        _ => None,
                    }
                }
            };
            resolved[index] = matched;
            if matched.is_some() {
                log::debug!(
                    "nzbvfs: repair release={} volume={} matched to PAR2 file {:?} by {}",
                    self.release,
                    descriptor.name,
                    matched.and_then(|i| files.get(i)).map(|f| &f.name),
                    if by_length.is_some() {
                        "unique length"
                    } else {
                        "length and hash"
                    }
                );
            }
        }
        resolved
    }

    /// MD5 of the first 16 KiB of a volume, `None` when its head cannot be read.
    async fn head_hash(&self, descriptor: &VolumeDescriptor) -> Option<[u8; 16]> {
        let mut head: Vec<u8> = Vec::new();
        for segment in &descriptor.segments {
            let decoded = self.fetch_decoded(segment).await.ok()?;
            if decoded.begin != head.len() as u64 {
                return None;
            }
            head.extend_from_slice(&decoded.data);
            if head.len() >= 16 * 1024 {
                break;
            }
        }
        (head.len() as u64 >= descriptor.length.min(16 * 1024))
            .then(|| par_rs::hasher::md5_16k(&head))
    }

    async fn fetch_span(&self, segment: &SegmentRef) -> Result<crate::volume::Span, RepairFailure> {
        let decoded = self.fetch_decoded(segment).await?;
        Ok(crate::volume::Span {
            begin: decoded.begin,
            end: decoded.end,
        })
    }

    async fn fetch_decoded(&self, segment: &SegmentRef) -> Result<Decoded, RepairFailure> {
        let id = MessageId::parse(&segment.message_id)
            .map_err(|error| RepairFailure::Geometry(error.to_string()))?;
        self.source
            .fetch(&id, SizeHint::encoded(segment.encoded_bytes))
            .await
            .map_err(|error: ArticleError| RepairFailure::Repair(error.to_string()))
    }
}

/// How much repair a release may do, and where a repaired article goes.
///
/// One policy is shared by every release the engine opens, so the counters
/// are the process-wide totals the SAB `/metrics` page reports.
#[derive(Clone)]
pub struct RepairPolicy {
    max_blocks_per_hour: u32,
    deadline: Duration,
    sink: Arc<dyn RepairSink>,
    counters: Arc<RepairCounters>,
    budget: Arc<RepairBudget>,
}

impl RepairPolicy {
    pub fn new(max_blocks_per_hour: u32, deadline: Duration, sink: Arc<dyn RepairSink>) -> Self {
        RepairPolicy {
            max_blocks_per_hour,
            deadline,
            sink,
            counters: Arc::new(RepairCounters::default()),
            budget: Arc::new(RepairBudget::new(max_blocks_per_hour)),
        }
    }

    pub fn deadline(&self) -> Duration {
        self.deadline
    }

    pub fn max_blocks_per_hour(&self) -> u32 {
        self.max_blocks_per_hour
    }

    pub fn counters(&self) -> Arc<RepairCounters> {
        self.counters.clone()
    }

    pub(crate) fn session<S: ByteSource>(
        &self,
        source: Arc<S>,
        parity: &ParityLayout,
        volumes: &[VolumeLayout],
        status: Arc<RepairStatus>,
        release: &str,
    ) -> Arc<RepairSession<S>> {
        // No article is fetched here: recovery volumes stay lazy until a
        // repair needs them.
        let descriptors = volumes
            .iter()
            .map(|volume| VolumeDescriptor {
                name: volume.name.clone(),
                length: volume.length,
                segments: volume.segments.clone(),
            })
            .collect();
        Arc::new(RepairSession {
            source,
            layout: parity.clone(),
            descriptors,
            budget: self.budget.clone(),
            counters: self.counters.clone(),
            status,
            sink: self.sink.clone(),
            deadline: self.deadline,
            busy: AtomicBool::new(false),
            idle: tokio::sync::Notify::new(),
            release: release.to_string(),
            repaired_logged: Mutex::new(HashSet::new()),
        })
    }
}

/// The repair policy and the state cell of the title being opened.
#[derive(Clone, Copy)]
pub struct RepairContext<'a> {
    pub policy: &'a RepairPolicy,
    pub status: &'a Arc<RepairStatus>,
    pub release: &'a str,
}

/// The sink used when there is no segment cache: the repaired bytes serve the
/// read that asked for them, but nothing is kept for the next read.
pub struct NullRepairSink;

impl RepairSink for NullRepairSink {
    fn store(&self, _id: &MessageId, _decoded: &Decoded) {}
}

impl From<RepairFailure> for ReadError {
    fn from(failure: RepairFailure) -> Self {
        ReadError::Repair {
            detail: failure.to_string(),
        }
    }
}

impl From<RepairFailure> for OpenError {
    fn from(failure: RepairFailure) -> Self {
        OpenError::InvalidLayout {
            detail: failure.to_string(),
        }
    }
}

#[cfg(test)]
mod resolve_tests {
    use super::*;
    use crate::layout::VolumeLayout;

    /// Serves each posted blob as one article, keyed by its message-id.
    struct Blobs(HashMap<String, Vec<u8>>);

    impl ByteSource for Blobs {
        async fn fetch(&self, id: &MessageId, _hint: SizeHint) -> Result<Decoded, ArticleError> {
            let data = self
                .0
                .get(id.as_str())
                .cloned()
                .ok_or_else(|| ArticleError::Missing { tried: Vec::new() })?;
            Ok(Decoded {
                begin: 0,
                end: data.len() as u64,
                data: Bytes::from(data),
                crc_ok: Some(true),
                meta: YencMeta::default(),
            })
        }
    }

    fn blob(seed: u8, len: usize) -> Vec<u8> {
        (0..len)
            .map(|n| (n as u8).wrapping_mul(seed).wrapping_add(seed ^ 0x5a))
            .collect()
    }

    fn par2_file(name: &str, data: &[u8], hash: bool) -> ParityFileLayout {
        ParityFileLayout {
            name: name.into(),
            size: data.len() as u64,
            first_slice: 0,
            slices: 1,
            md5_16k: if hash {
                par_rs::hasher::md5_16k(data)
            } else {
                [0u8; 16]
            },
        }
    }

    /// A session over `par2` files and the NZB volumes `nzb` (name, bytes).
    fn session(par2: Vec<ParityFileLayout>, nzb: &[(&str, Vec<u8>)]) -> RepairSession<Blobs> {
        let mut blobs = HashMap::new();
        let mut descriptors = Vec::new();
        for (index, (name, data)) in nzb.iter().enumerate() {
            let id = format!("<vol{index}@test>");
            blobs.insert(id.clone(), data.clone());
            descriptors.push(VolumeDescriptor {
                name: (*name).into(),
                length: data.len() as u64,
                segments: vec![SegmentRef {
                    message_id: id,
                    number: 1,
                    encoded_bytes: data.len() as u64,
                }],
            });
        }
        let empty = VolumeLayout {
            name: "set.par2".into(),
            length: 0,
            segments: Vec::new(),
        };
        RepairSession {
            source: Arc::new(Blobs(blobs)),
            layout: ParityLayout {
                set_id: [1; 16],
                block_size: 4096,
                usable_recovery: 1,
                index: empty,
                volumes: Vec::new(),
                files: par2,
            },
            descriptors,
            budget: Arc::new(RepairBudget::new(64)),
            counters: Arc::new(RepairCounters::default()),
            status: Arc::new(RepairStatus::default()),
            sink: Arc::new(NullRepairSink),
            deadline: Duration::from_secs(5),
            busy: AtomicBool::new(false),
            idle: tokio::sync::Notify::new(),
            release: "test".into(),
            repaired_logged: Mutex::new(HashSet::new()),
        }
    }

    /// Equal-length volumes, every name differing from the PAR2 set, plus an
    /// extra equal-length volume that is not in the set. Elimination used to
    /// hand the leftover PAR2 file to the extra volume.
    #[tokio::test]
    async fn an_extra_equal_length_volume_never_takes_a_par2_file_by_elimination() {
        let (a, b, extra) = (blob(3, 20_000), blob(7, 20_000), blob(11, 20_000));
        let session = session(
            vec![
                par2_file("p.part1.rar", &a, true),
                par2_file("p.part2.rar", &b, true),
            ],
            &[("x.1.rar", a), ("x.extra.rar", extra), ("x.2.rar", b)],
        );
        let resolved = session.resolve_files().await;
        assert_eq!(resolved, vec![Some(0), None, Some(1)]);
    }

    /// Equal lengths: the 16 KiB hash decides, whatever the order.
    #[tokio::test]
    async fn equal_length_volumes_are_matched_by_hash() {
        let (a, b, c) = (blob(3, 20_000), blob(7, 20_000), blob(13, 20_000));
        let session = session(
            vec![
                par2_file("p.part1.rar", &a, true),
                par2_file("p.part2.rar", &b, true),
                par2_file("p.part3.rar", &c, true),
            ],
            &[("x.3.rar", c), ("x.1.rar", a), ("x.2.rar", b)],
        );
        assert_eq!(
            session.resolve_files().await,
            vec![Some(2), Some(0), Some(1)]
        );
    }

    /// A unique length is enough on its own.
    #[tokio::test]
    async fn a_unique_length_matches_without_a_hash() {
        let a = blob(3, 20_000);
        let session = session(
            vec![par2_file("p.part1.rar", &a, false)],
            &[("renamed.rar", a)],
        );
        assert_eq!(session.resolve_files().await, vec![Some(0)]);
    }

    /// Layouts stored before the hash existed hold zeros: equal lengths then
    /// decline instead of guessing.
    #[tokio::test]
    async fn equal_lengths_with_unknown_hashes_decline() {
        let (a, b) = (blob(3, 20_000), blob(7, 20_000));
        let session = session(
            vec![
                par2_file("p.part1.rar", &a, false),
                par2_file("p.part2.rar", &b, false),
            ],
            &[("x.1.rar", a), ("x.2.rar", b)],
        );
        assert_eq!(session.resolve_files().await, vec![None, None]);
    }

    /// A read that finds a repair running waits for it instead of failing.
    #[tokio::test]
    async fn wait_idle_resolves_when_the_running_repair_finishes() {
        let session = Arc::new(session(Vec::new(), &[]));
        session.busy.store(true, Ordering::Release);
        let waiter = {
            let session = session.clone();
            tokio::spawn(async move { session.wait_idle().await })
        };
        tokio::time::sleep(Duration::from_millis(20)).await;
        assert!(!waiter.is_finished());
        session.busy.store(false, Ordering::Release);
        session.idle.notify_waiters();
        tokio::time::timeout(Duration::from_secs(1), waiter)
            .await
            .expect("waiter resolves")
            .unwrap();
    }
}
