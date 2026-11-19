//! Build a release from an NZB: classify, probe, walk the RAR headers, check
//! the size invariant, and return a serialisable layout.

use std::collections::BTreeMap;
use std::sync::Arc;

use atlas::archive;
use nzbvfs_nzb::{Nzb, NzbFile};

use crate::classify::{self, Analysis};
use crate::error::{OpenError, invalid, mismatch, unsupported};
use crate::layout::{Chunk, Container, Layout, MemberLayout, SegmentRef, VolumeLayout};
use crate::member::Member;
use crate::rar_layout::{self, RarFileHead, RarFormat};
use crate::recovery::{self, RepairContext};
use crate::source::ByteSource;
use crate::volume::Volume;

const FIRST_PREFIX: usize = 4 * 1024;
const HEAD_CAP: usize = 1024 * 1024;
const TAIL_CAP: usize = 16 * 1024 * 1024;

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
    head: RarFileHead,
    length: u64,
}

impl<S: ByteSource> Clone for Probe<S> {
    fn clone(&self) -> Self {
        Probe {
            volume: self.volume.clone(),
            head: self.head.clone(),
            length: self.length,
        }
    }
}

async fn open_rar<S: ByteSource>(
    source: Arc<S>,
    nzb: &Nzb,
    analysis: &Analysis,
    repair: Option<RepairContext<'_>>,
) -> Opened<S> {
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
        let probe = probe_rar(volumes[index].clone(), format).await?;
        probes.insert(index, probe);
    }
    let first = probes
        .get(&0)
        .cloned()
        .ok_or_else(|| invalid("first RAR volume was not probed"))?;
    check_same_member(&probes, &first.head)?;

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

    let starts_agree = second
        .as_ref()
        .map(|second| second.head.data_start == first.head.data_start)
        .unwrap_or(true)
        && last.head.data_start == first.head.data_start;

    if count == 1 {
        starts.push(first.head.data_start);
        lens.push(first.head.data_len);
    } else if let Some(second) = &second {
        if count == 2 {
            starts.extend([first.head.data_start, last.head.data_start]);
            lens.extend([first.head.data_len, last.head.data_len]);
        } else if starts_agree {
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
        for (index, volume) in volumes.iter().enumerate() {
            let probe = probe_rar(volume.clone(), format).await?;
            check_same_member(&BTreeMap::from([(index, probe.clone())]), &first.head)?;
            starts.push(probe.head.data_start);
            lens.push(probe.head.data_len);
            probes.insert(index, probe);
        }
    }

    let sum = sum_u64(&lens)?;
    let declared = first.head.member_size;
    if let Some(declared) = declared
        && declared != sum
    {
        // The probe-and-assume-uniform guess disagrees with the header's own
        // whole-member size. Walk every volume's head: this is the fallback
        // the design requires, not a silent acceptance.
        starts.clear();
        lens.clear();
        for (index, volume) in volumes.iter().enumerate() {
            let probe = probe_rar(volume.clone(), format).await?;
            check_same_member(&BTreeMap::from([(index, probe.clone())]), &first.head)?;
            starts.push(probe.head.data_start);
            lens.push(probe.head.data_len);
            probes.insert(index, probe);
        }
        let walked = sum_u64(&lens)?;
        if walked != declared {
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
        volume.set_length(length).map_err(OpenError::from)?;
    }

    let mut volume_layouts = Vec::with_capacity(count);
    for volume in &volumes {
        volume_layouts.push(volume.layout().map_err(OpenError::from)?);
    }
    let chunks: Vec<Chunk> = starts
        .iter()
        .zip(&lens)
        .enumerate()
        .map(|(index, (start, len))| Chunk {
            volume: index,
            data_start: *start,
            len: *len,
        })
        .collect();

    let mut layout = Layout::new(match format {
        RarFormat::Rar4 => Container::Rar4,
        RarFormat::Rar5 => Container::Rar5,
    });
    layout.volumes = volume_layouts;
    layout.members.push(MemberLayout {
        name: first.head.name.clone(),
        size: member_size,
        chunks,
    });
    finish(layout, volumes, &source, nzb, repair).await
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
        if probe.head.member_size != first.member_size {
            return Err(invalid(format!(
                "RAR volume {index} declares member size {:?}, volume 0 declares {:?}",
                probe.head.member_size, first.member_size
            )));
        }
    }
    Ok(())
}

async fn probe_rar<S: ByteSource>(
    volume: Arc<Volume<S>>,
    format: RarFormat,
) -> Result<Probe<S>, OpenError> {
    let (_first, last) = volume.init().await?;
    let length = last.end;
    let mut cap = FIRST_PREFIX;
    loop {
        let head_bytes = volume.prefix(cap).await?;
        match rar_layout::parse_head(&head_bytes, format)? {
            rar_layout::ParsedHead::Complete(head) => {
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
                let expected = rar_layout::expected_end(&volume, format, data_end).await?;
                if expected != length {
                    return Err(mismatch(
                        expected,
                        length,
                        format!(
                            "RAR volume {:?} headers and yEnc extents disagree",
                            volume.name
                        ),
                    ));
                }
                return Ok(Probe {
                    volume,
                    head,
                    length,
                });
            }
            rar_layout::ParsedHead::NeedMore(needed) => {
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
    if analysis.sevenz.len() != 1 {
        return Err(unsupported(
            "multi-volume 7z sets are not supported; only a single stored .7z",
        ));
    }
    let index = analysis.sevenz[0].1;
    let file = nzb.files.get(index).ok_or_else(|| OpenError::Nzb {
        detail: format!("7z index {index} is outside the NZB"),
    })?;
    let (volume, _) = volume_for(source.clone(), file)?;
    let (first, last) = volume.init().await?;
    if first.begin != 0 {
        return Err(invalid("7z volume does not begin at byte 0"));
    }
    let length = last.end;
    let head = volume.prefix(FIRST_PREFIX).await?;
    let start = atlas::archive::sevenz::start(&head)
        .ok_or_else(|| invalid("7z signature header is missing or corrupt"))?;
    let (tail_start, tail) = volume.tail(TAIL_CAP).await?;
    let _ = tail_start;
    let listing = atlas::archive::sevenz::list(&head, &tail);
    if listing.encrypted {
        return Err(unsupported("7z archive is encrypted"));
    }
    if listing.damaged || !listing.complete {
        return Err(invalid("7z header is damaged or incomplete"));
    }
    let coders = listing
        .packer
        .as_deref()
        .and_then(|packer| packer.split(" · coders ").nth(1));
    if coders != Some("Copy") {
        return Err(unsupported(format!(
            "7z member is compressed or uses an unsupported coder ({:?})",
            listing.packer
        )));
    }
    let mut inner = listing
        .files
        .iter()
        .filter(|file| file.size.unwrap_or(0) > 0);
    let member = inner
        .next()
        .ok_or_else(|| invalid("7z archive has no non-empty file"))?;
    if inner.next().is_some() {
        return Err(unsupported(
            "7z archive holds more than one non-empty file; only a single stored member is supported",
        ));
    }
    let member_size = member
        .size
        .ok_or_else(|| invalid("7z member has no size"))?;
    if member_size != start.offset {
        return Err(unsupported(format!(
            "7z stored member is {member_size} bytes but its packed stream is {}",
            start.offset
        )));
    }
    let expected = 32u64
        .checked_add(start.offset)
        .and_then(|n| n.checked_add(start.size))
        .ok_or_else(|| invalid("7z length overflows"))?;
    if expected != length {
        return Err(mismatch(
            expected,
            length,
            "7z header length and yEnc extents disagree",
        ));
    }

    let mut layout = Layout::new(Container::SevenZip);
    layout
        .volumes
        .push(volume.layout().map_err(OpenError::from)?);
    layout.members.push(MemberLayout {
        name: member.name.clone(),
        size: member_size,
        chunks: vec![Chunk {
            volume: 0,
            data_start: 32,
            len: start.offset,
        }],
    });
    finish(layout, vec![volume], &source, nzb, repair).await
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
        );
        for volume in &volumes {
            volume.attach_repair(session.clone());
        }
    }
    let members: Vec<Arc<Member<S>>> = layout
        .members
        .iter()
        .map(|member| Arc::new(Member::new(member.clone(), volumes.clone())))
        .collect();
    Ok((Arc::new(layout), members))
}
