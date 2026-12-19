//! Build a release from an NZB: classify, probe, walk the RAR headers, check
//! the size invariant, and return a serialisable layout.

use std::collections::BTreeMap;
use std::sync::Arc;

use atlas::archive;
use futures_util::StreamExt;
use futures_util::stream;
use nzbvfs_nzb::{Nzb, NzbFile};

use crate::classify::{self, Analysis};
use crate::error::{OpenError, invalid, mismatch, unsupported};
use crate::layout::{Chunk, Container, Crypt, Layout, MemberLayout, SegmentRef, VolumeLayout};
use crate::member::Member;
use crate::rar_layout::{self, RarFileHead, RarFormat};
use crate::rar5_crypt::{BLOCK, Password};
use crate::recovery::{self, RepairContext};
use crate::source::ByteSource;
use crate::volume::Volume;

const FIRST_PREFIX: usize = 4 * 1024;
const HEAD_CAP: usize = 1024 * 1024;

/// A built release: its stored layout and the live members over it.
type Opened<S> = Result<(Arc<Layout>, Vec<Arc<Member<S>>>), OpenError>;

pub(crate) async fn build<S: ByteSource>(
    source: Arc<S>,
    nzb: &Nzb,
    repair: Option<RepairContext<'_>>,
) -> Opened<S> {
    let analysis = classify::analyse(nzb);
    if analysis.is_empty() {
        return Err(OpenError::Nzb {
            detail: "NZB has no files".into(),
        });
    }

    let families = [
        !analysis.rar.is_empty(),
        !analysis.sevenz.is_empty(),
        !analysis.zip.is_empty(),
    ]
    .into_iter()
    .filter(|present| *present)
    .count();
    if families > 1 {
        return Err(unsupported("release mixes more than one archive format"));
    }

    // Parity discovery is deliberately not done here. It reads the PAR2 index
    // volume, which on a large release is many articles, and a release this
    // mount refuses (an encrypted archive, say) would pay for all of it before
    // being refused. The families below probe the release's own structure
    // first, and `finish` discovers parity once the layout is known good.
    if !analysis.rar.is_empty() {
        return open_rar(source, nzb, &analysis, repair).await;
    }
    if !analysis.sevenz.is_empty() {
        return open_sevenz(source, nzb, &analysis, repair).await;
    }
    if !analysis.zip.is_empty() {
        return Err(unsupported("ZIP archives are not supported yet"));
    }
    if !analysis.plain.is_empty() {
        return open_plain(source, nzb, &analysis, repair).await;
    }
    if !analysis.par2.is_empty() {
        return Err(unsupported(
            "release carries PAR2 parity data but no media or archive",
        ));
    }
    Err(unsupported("release has no media or archive files"))
}

fn volume_for<S: ByteSource>(
    source: Arc<S>,
    file: &NzbFile,
) -> Result<(Arc<Volume<S>>, VolumeLayout), OpenError> {
    let name = classify::subject_name(&file.subject);
    let segments: Vec<SegmentRef> = file
        .segments
        .iter()
        .map(|segment| SegmentRef {
            message_id: segment.message_id.as_str().to_string(),
            number: segment.number,
            encoded_bytes: segment.bytes,
        })
        .collect();
    let layout = VolumeLayout {
        name: name.clone(),
        length: 0,
        segments,
    };
    let volume = Arc::new(Volume::new(name, layout.segments.clone(), source)?);
    Ok((volume, layout))
}

struct Probe<S: ByteSource> {
    volume: Arc<Volume<S>>,
    /// The file blocks at the start of the volume, in order. A volume can
    /// open with small members (`.nfo`, `.jpg`) before the one that spans
    /// volumes.
    heads: Vec<RarFileHead>,
    /// The block of the set's member, once chosen from `heads`.
    head: RarFileHead,
    length: u64,
}

impl<S: ByteSource> Clone for Probe<S> {
    fn clone(&self) -> Self {
        Probe {
            volume: self.volume.clone(),
            heads: self.heads.clone(),
            head: self.head.clone(),
            length: self.length,
        }
    }
}

impl<S: ByteSource> Probe<S> {
    /// Choose the set's member from the first volume: the one that continues
    /// into the next volume, else (a single volume) the largest.
    fn select_primary(&mut self, count: usize) {
        let chosen = if count > 1 {
            self.heads
                .iter()
                .rev()
                .find(|head| head.split_after)
                .or_else(|| self.heads.first())
        } else {
            self.heads
                .iter()
                .rev()
                .max_by_key(|head| head.member_size.unwrap_or(head.data_len))
        };
        if let Some(chosen) = chosen {
            self.head = chosen.clone();
        }
    }

    /// Choose the block of the member called `name`. A volume with no such
    /// block belongs to a different member.
    fn select_named(&mut self, index: usize, name: &str) -> Result<(), OpenError> {
        match self.heads.iter().find(|head| head.name == name) {
            Some(head) => {
                self.head = head.clone();
                Ok(())
            }
            None => Err(invalid(format!(
                "RAR volume {index} names {:?} but volume 0 names {name:?}",
                self.heads.first().map_or("", |head| head.name.as_str())
            ))),
        }
    }
}

async fn open_rar<S: ByteSource>(
    source: Arc<S>,
    nzb: &Nzb,
    analysis: &Analysis,
    repair: Option<RepairContext<'_>>,
) -> Opened<S> {
    let password = Password::new(nzb.password());
    let password = &password;
    let entries: Vec<usize> = analysis.rar.iter().map(|(_, index)| *index).collect();
    let mut volumes = Vec::with_capacity(entries.len());
    for index in entries {
        let file = nzb.files.get(index).ok_or_else(|| OpenError::Nzb {
            detail: format!("RAR index {index} is outside the NZB"),
        })?;
        let (volume, _) = volume_for(source.clone(), file)?;
        volumes.push(volume);
    }
    if volumes.is_empty() {
        return Err(invalid("RAR set has no volumes"));
    }

    let first_head = volumes[0].clone();
    let (_, _) = first_head.init().await?;
    let prefix = first_head.prefix(FIRST_PREFIX).await?;
    let format = match archive::identify(&prefix) {
        archive::Format::Rar4 => RarFormat::Rar4,
        archive::Format::Rar5 => RarFormat::Rar5,
        other => {
            return Err(unsupported(format!(
                "RAR-named release sniffs as {other:?}, not RAR"
            )));
        }
    };

    let count = volumes.len();
    let mut probes: BTreeMap<usize, Probe<S>> = BTreeMap::new();
    for index in probe_indices(count) {
        if probes.contains_key(&index) {
            continue;
        }
        let mut probe = probe_rar(volumes[index].clone(), format, password).await?;
        match probes.get(&0).map(|first| first.head.name.clone()) {
            Some(name) => probe.select_named(index, &name)?,
            None => probe.select_primary(count),
        }
        probes.insert(index, probe);
    }
    let first = probes
        .get(&0)
        .cloned()
        .ok_or_else(|| invalid("first RAR volume was not probed"))?;
    check_same_member(&probes, &first.head)?;
    // An encrypted set needs every volume's data range to find each part's
    // CBC chaining value: no volume's header may be assumed from its
    // neighbours.
    let encrypted = first.head.crypt.is_some();

    let mut starts: Vec<u64> = Vec::with_capacity(count);
    let mut lens: Vec<u64> = Vec::with_capacity(count);

    let second = if count > 1 {
        probes.get(&1).cloned()
    } else {
        None
    };
    let last = probes
        .get(&(count - 1))
        .cloned()
        .ok_or_else(|| invalid("last RAR volume was not probed"))?;

    // Compare the two continuation volumes with each other: in a RAR5 set
    // with many volumes, volume 0's main-archive header differs from
    // continuation volumes (vol_number absent, archive comment, etc.) so its
    // data_start is routinely different. What matters for the uniform-middle
    // fast path is that the continuation volumes (1 and count-1) agree.
    let starts_agree = second
        .as_ref()
        .map(|second| second.head.data_start == last.head.data_start)
        .unwrap_or(true);

    if count == 1 {
        starts.push(first.head.data_start);
        lens.push(first.head.data_len);
    } else if let Some(second) = &second {
        if count == 2 {
            starts.extend([first.head.data_start, last.head.data_start]);
            lens.extend([first.head.data_len, last.head.data_len]);
        } else if starts_agree && !encrypted {
            starts.push(first.head.data_start);
            lens.push(first.head.data_len);
            for _ in 1..count - 1 {
                starts.push(second.head.data_start);
                lens.push(second.head.data_len);
            }
            starts.push(last.head.data_start);
            lens.push(last.head.data_len);
        }
    }

    if starts.is_empty() {
        walk_every_volume(&volumes, format, password, &first.head, &mut probes).await?;
        for index in 0..count {
            let probe = probes
                .get(&index)
                .ok_or_else(|| invalid("RAR volume probe missing after walk"))?;
            starts.push(probe.head.data_start);
            lens.push(probe.head.data_len);
        }
    }

    let sum = sum_u64(&lens)?;
    let (declared, sizes_disagree) = declared_member_size(&probes, &first.head, &last.head);
    if encrypted {
        unpad(&mut lens, declared)?;
    } else if sizes_disagree || declared.map_or(count > 2, |declared| declared != sum) {
        // Either the probe-and-assume-uniform guess disagrees with the
        // header's own whole-member size, or the header declares none (a
        // RAR4/RAR5 unknown-size flag) so nothing checks the guess for the
        // unprobed middle volumes, or the volumes declare different sizes
        // (a provisional first-volume size). Walk every volume's head: a
        // member size is exact or the open fails, never a guess.
        starts.clear();
        lens.clear();
        walk_every_volume(&volumes, format, password, &first.head, &mut probes).await?;
        for index in 0..count {
            let probe = probes
                .get(&index)
                .ok_or_else(|| invalid("RAR volume probe missing after walk"))?;
            starts.push(probe.head.data_start);
            lens.push(probe.head.data_len);
        }
        let walked = sum_u64(&lens)?;
        if let Some(declared) = declared
            && walked != declared
        {
            return Err(mismatch(
                declared,
                walked,
                "RAR volumes' data lengths do not sum to the member size",
            ));
        }
    }

    let member_size = sum_u64(&lens)?;

    // Give unprobed middle volumes the length their neighbours imply. Their
    // header was not downloaded, so this is the documented uniform-middle
    // assumption; the probed first/last lengths and the whole-member sum are
    // the checks on it.
    let end_overhead = last
        .length
        .saturating_sub(last.head.data_start.saturating_add(last.head.data_len));
    for (index, volume) in volumes.iter().enumerate() {
        if probes.contains_key(&index) {
            continue;
        }
        let length = starts[index]
            .saturating_add(lens[index])
            .saturating_add(end_overhead);
        volume
            .set_inferred_length(length)
            .map_err(OpenError::from)?;
    }

    let mut volume_layouts = Vec::with_capacity(count);
    for volume in &volumes {
        volume_layouts.push(volume.layout().map_err(OpenError::from)?);
    }
    let mut crypt: Option<Crypt> = None;
    let mut chunks: Vec<Chunk> = Vec::with_capacity(count);
    // RAR encrypts the member as one CBC stream across volumes: only the
    // first volume's record IV chains; a later part chains from the last
    // ciphertext block of the part before it. `Chunk.iv` holds that
    // effective chaining value, so a read never leaves its own volume.
    let mut chain: Option<[u8; 16]> = None;
    for (index, (start, len)) in starts.iter().zip(&lens).enumerate() {
        let packed = probes.get(&index).map_or(0, |probe| probe.head.data_len);
        let iv = match probes
            .get(&index)
            .and_then(|probe| probe.head.crypt.as_ref())
        {
            Some(file) => {
                let key = Crypt {
                    key: Some(file.key),
                    kdf_count: file.kdf_count,
                    salt: file.salt,
                    check: file.check,
                };
                match &crypt {
                    None => crypt = Some(key),
                    Some(known) if known.key == key.key => {}
                    Some(_) => {
                        return Err(unsupported(
                            "RAR5 volumes encrypt the member under different keys",
                        ));
                    }
                }
                let effective = chain.unwrap_or(file.iv);
                if packed >= BLOCK as u64 {
                    let mut last = [0u8; BLOCK];
                    let at = start
                        .checked_add(packed - BLOCK as u64)
                        .ok_or_else(|| invalid("RAR data end overflows"))?;
                    volumes[index]
                        .read_at(at, &mut last)
                        .await
                        .map_err(OpenError::from)?;
                    chain = Some(last);
                } else {
                    // An empty part carries the chaining value forward.
                    chain = Some(effective);
                }
                Some(effective)
            }
            None if encrypted => {
                return Err(invalid(format!(
                    "encrypted RAR5 volume {index} has no encryption record"
                )));
            }
            None => None,
        };
        chunks.push(Chunk {
            volume: index,
            data_start: *start,
            len: *len,
            iv,
        });
    }

    let mut layout = Layout::new(match format {
        RarFormat::Rar4 => Container::Rar4,
        RarFormat::Rar5 => Container::Rar5,
    });
    layout.volumes = volume_layouts;
    layout.crypt = crypt;
    layout.members.push(MemberLayout {
        name: first.head.name.clone(),
        size: member_size,
        chunks,
    });
    finish(layout, volumes, &source, nzb, repair).await
}

/// Turn an encrypted set's packed lengths into member bytes. Every part but
/// the last holds whole blocks of member data; the last is padded to a block,
/// and the header's member size says by how much.
fn unpad(lens: &mut [u64], declared: Option<u64>) -> Result<(), OpenError> {
    let declared =
        declared.ok_or_else(|| unsupported("encrypted RAR5 member does not declare its size"))?;
    let packed = sum_u64(lens)?;
    let padding = packed
        .checked_sub(declared)
        .filter(|pad| *pad < BLOCK as u64);
    let last = lens.last_mut();
    match (padding, last) {
        (Some(padding), Some(last)) if *last > padding => {
            *last -= padding;
            Ok(())
        }
        _ => Err(mismatch(
            declared,
            packed,
            "encrypted RAR volumes' data lengths do not cover the member size",
        )),
    }
}

/// Probe every volume that is not already in `probes`, concurrently, then
/// verify each probe belongs to the same member as `first`. Reuses entries
/// already in `probes` (indices 0, 1, count-1 from the fast-path probe set)
/// without re-fetching their head articles.
async fn walk_every_volume<S: ByteSource>(
    volumes: &[Arc<Volume<S>>],
    format: RarFormat,
    password: &Password,
    first: &RarFileHead,
    probes: &mut BTreeMap<usize, Probe<S>>,
) -> Result<(), OpenError> {
    let pending: Vec<(usize, Arc<Volume<S>>)> = volumes
        .iter()
        .enumerate()
        .filter(|(index, _)| !probes.contains_key(index))
        .map(|(index, volume)| (index, volume.clone()))
        .collect();
    let probed: Vec<(usize, Probe<S>)> = stream::iter(pending)
        .map(|(index, volume)| async move {
            let mut probe = probe_rar(volume, format, password).await?;
            probe.select_named(index, &first.name)?;
            Ok::<(usize, Probe<S>), OpenError>((index, probe))
        })
        .buffer_unordered(16)
        .collect::<Vec<Result<(usize, Probe<S>), OpenError>>>()
        .await
        .into_iter()
        .collect::<Result<Vec<_>, OpenError>>()?;
    for (index, probe) in probed {
        probes.insert(index, probe);
    }
    check_same_member(probes, first)?;
    Ok(())
}

fn probe_indices(count: usize) -> Vec<usize> {
    match count {
        0 => Vec::new(),
        1 => vec![0],
        2 => vec![0, 1],
        _ => vec![0, 1, count - 1],
    }
}

fn check_same_member<S: ByteSource>(
    probes: &BTreeMap<usize, Probe<S>>,
    first: &RarFileHead,
) -> Result<(), OpenError> {
    for (index, probe) in probes {
        if probe.head.name != first.name {
            return Err(invalid(format!(
                "RAR volume {index} names {:?} but volume 0 names {:?}",
                probe.head.name, first.name
            )));
        }
        if probe.head.format != first.format {
            return Err(invalid(format!(
                "RAR volume {index} is a different format from volume 0"
            )));
        }
        if probe.head.crypt.is_some() != first.crypt.is_some() {
            return Err(invalid(format!(
                "RAR volume {index} and volume 0 disagree on encryption"
            )));
        }
    }
    Ok(())
}

/// The member size the set declares, and whether its volumes disagree on it.
///
/// Archivers write a provisional unpacked size (or the "unknown" flag) into
/// the first volume and correct it only in the volume being written when the
/// member ends, since finished volumes are not rewritten (WI-5818: three live
/// RAR5 sets whose volume 0 declares a 4096-aligned ~0.88 of the size that the
/// last volume declares and the data areas bear out). The last volume's size
/// is the authority. A disagreement is never trusted on its own: the caller
/// walks every volume and requires the data areas to sum to it exactly.
fn declared_member_size<S: ByteSource>(
    probes: &BTreeMap<usize, Probe<S>>,
    first: &RarFileHead,
    last: &RarFileHead,
) -> (Option<u64>, bool) {
    let disagree = probes
        .values()
        .any(|probe| probe.head.member_size != first.member_size);
    if disagree {
        (last.member_size.or(first.member_size), true)
    } else {
        (first.member_size, false)
    }
}

async fn probe_rar<S: ByteSource>(
    volume: Arc<Volume<S>>,
    format: RarFormat,
    password: &Password,
) -> Result<Probe<S>, OpenError> {
    let (_first, last) = volume.init().await?;
    let length = last.end;
    let mut cap = FIRST_PREFIX;
    loop {
        let head_bytes = volume.prefix(cap).await?;
        let scan = HEAD_CAP.min(usize::try_from(length).unwrap_or(usize::MAX));
        match rar_layout::parse_heads(&head_bytes, format, password, scan)? {
            rar_layout::ParsedHeads::Complete(heads) => {
                // The blocks are contiguous, so the end walk starts after the
                // last one.
                let head = heads
                    .last()
                    .cloned()
                    .ok_or_else(|| invalid("RAR volume has no file block"))?;
                let data_end = head
                    .data_start
                    .checked_add(head.data_len)
                    .ok_or_else(|| invalid("RAR data end overflows"))?;
                if data_end > length {
                    return Err(mismatch(
                        data_end,
                        length,
                        format!(
                            "RAR volume {:?} data block runs past its yEnc extent",
                            volume.name
                        ),
                    ));
                }
                let expected =
                    rar_layout::expected_end(&volume, format, head.header_key.as_ref(), data_end)
                        .await?;
                if expected < length {
                    // A release tool may zero-pad a volume to a round size
                    // past its end-of-archive block (WI-4440). Only that
                    // bounded, all-zero tail is accepted.
                    rar_layout::check_zero_padding(&volume, expected, length).await?;
                } else if expected != length {
                    return Err(mismatch(
                        expected,
                        length,
                        format!(
                            "RAR volume {:?} headers and yEnc extents disagree",
                            volume.name
                        ),
                    ));
                }
                let head = heads.first().cloned().unwrap_or(head);
                return Ok(Probe {
                    volume,
                    heads,
                    head,
                    length,
                });
            }
            rar_layout::ParsedHeads::NeedMore(needed) => {
                let needed = usize::try_from(needed).unwrap_or(usize::MAX);
                if needed > HEAD_CAP {
                    return Err(unsupported(format!(
                        "archive header needs {needed} bytes, above the {HEAD_CAP}-byte probe cap"
                    )));
                }
                if needed <= cap {
                    return Err(invalid(format!(
                        "archive header asked for {needed} bytes but {cap} were supplied"
                    )));
                }
                cap = needed.min(HEAD_CAP);
            }
        }
    }
}

fn sum_u64(values: &[u64]) -> Result<u64, OpenError> {
    values.iter().try_fold(0u64, |total, value| {
        total
            .checked_add(*value)
            .ok_or_else(|| invalid("size sum overflows u64"))
    })
}

async fn open_plain<S: ByteSource>(
    source: Arc<S>,
    nzb: &Nzb,
    analysis: &Analysis,
    repair: Option<RepairContext<'_>>,
) -> Opened<S> {
    let index = analysis
        .plain
        .iter()
        .copied()
        .find(|index| {
            nzb.files
                .get(*index)
                .map(|file| {
                    classify::subject_name(&file.subject)
                        .rsplit_once('.')
                        .is_some_and(|(_, ext)| classify::is_media_extension(ext))
                })
                .unwrap_or(false)
        })
        .or_else(|| analysis.plain.first().copied())
        .ok_or_else(|| unsupported("release has no plain member"))?;
    let file = nzb.files.get(index).ok_or_else(|| OpenError::Nzb {
        detail: format!("plain index {index} is outside the NZB"),
    })?;
    let (volume, _) = volume_for(source.clone(), file)?;
    let (first, last) = volume.init().await?;
    if first.begin != 0 {
        return Err(invalid("plain member does not begin at byte 0"));
    }
    let size = last.end;
    if size == 0 {
        return Err(invalid("plain member is empty"));
    }
    let name = classify::subject_name(&file.subject);
    let mut layout = Layout::new(Container::Plain);
    layout
        .volumes
        .push(volume.layout().map_err(OpenError::from)?);
    layout.members.push(MemberLayout {
        name,
        size,
        chunks: vec![Chunk {
            volume: 0,
            data_start: 0,
            len: size,
            iv: None,
        }],
    });
    finish(layout, vec![volume], &source, nzb, repair).await
}

async fn open_sevenz<S: ByteSource>(
    source: Arc<S>,
    nzb: &Nzb,
    analysis: &Analysis,
    repair: Option<RepairContext<'_>>,
) -> Opened<S> {
    // A single `.7z` is part 0; a split set is `.7z.001`, `.7z.002`, ... and
    // must have no gap, because the archive is the volumes end to end.
    let parts: Vec<u32> = analysis.sevenz.iter().map(|(part, _)| *part).collect();
    if parts.len() > 1 {
        for (position, part) in parts.iter().enumerate() {
            let want = u32::try_from(position + 1).unwrap_or(u32::MAX);
            if *part != want {
                return Err(invalid(format!(
                    "7z set is missing volume {want:03} (found {part:03})"
                )));
            }
        }
    }
    let mut volumes = Vec::with_capacity(analysis.sevenz.len());
    let mut lengths = Vec::with_capacity(analysis.sevenz.len());
    let mut first_name = String::new();
    for (position, (_, index)) in analysis.sevenz.iter().enumerate() {
        let file = nzb.files.get(*index).ok_or_else(|| OpenError::Nzb {
            detail: format!("7z index {index} is outside the NZB"),
        })?;
        let (volume, _) = volume_for(source.clone(), file)?;
        let (first, last) = volume.init().await?;
        if first.begin != 0 {
            return Err(invalid("7z volume does not begin at byte 0"));
        }
        lengths.push(last.end);
        if position == 0 {
            first_name = classify::subject_name(&file.subject);
        }
        volumes.push(volume);
    }
    let members = crate::sevenz_map::map(&volumes, &lengths, &first_name).await?;

    let mut layout = Layout::new(Container::SevenZip);
    for volume in &volumes {
        layout
            .volumes
            .push(volume.layout().map_err(OpenError::from)?);
    }
    layout.members = members;
    finish(layout, volumes, &source, nzb, repair).await
}

async fn finish<S: ByteSource>(
    mut layout: Layout,
    volumes: Vec<Arc<Volume<S>>>,
    source: &Arc<S>,
    nzb: &Nzb,
    repair: Option<RepairContext<'_>>,
) -> Opened<S> {
    // Discovery is best-effort: a release with no PAR2 set, or one whose index
    // cannot be read, opens exactly as it did before repair existed. It runs
    // here, after the layout is known openable, so a release that cannot be
    // served is refused without paying for a PAR2 scan first.
    layout.parity = match repair {
        Some(_) => recovery::discover(source.clone(), nzb).await,
        None => None,
    };
    layout.validate()?;
    if let (Some(context), Some(parity)) = (repair, layout.parity.as_ref()) {
        let session = context.policy.session(
            source.clone(),
            parity,
            &layout.volumes,
            context.status.clone(),
            context.release,
        );
        for volume in &volumes {
            volume.attach_repair(session.clone());
        }
    }
    let key = layout.key();
    let members: Vec<Arc<Member<S>>> = layout
        .members
        .iter()
        .map(|member| Arc::new(Member::new(member.clone(), volumes.clone(), key)))
        .collect();
    Ok((Arc::new(layout), members))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn probe_indices_covers_only_the_boundary_volumes() {
        assert_eq!(probe_indices(0), Vec::<usize>::new());
        assert_eq!(probe_indices(1), vec![0]);
        assert_eq!(probe_indices(2), vec![0, 1]);
        assert_eq!(probe_indices(3), vec![0, 1, 2]);
        assert_eq!(probe_indices(100), vec![0, 1, 99]);
        // The real-world WI-5532 case: a 100-volume RAR5 release only ever
        // fetches heads for volumes 0, 1, and 99 on the fast path.
        let indices = probe_indices(100);
        assert_eq!(indices.len(), 3);
        assert_eq!(indices[0], 0);
        assert_eq!(indices[1], 1);
        assert_eq!(indices[2], 99);
    }
}
