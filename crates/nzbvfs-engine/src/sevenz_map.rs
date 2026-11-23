//! 7z release mapping through zipfast's member map.
//!
//! The map reads only the signature header and the archive's next header, so
//! this module hands it a sparse view of the volumes: bytes the map asks for
//! are fetched from the articles on demand and nothing else is. Stored
//! members come back as byte ranges per volume, the same [`Chunk`] shape the
//! RAR path produces. Anything that is not a plain stored member is refused
//! here, at intake, with the reason.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, Wake, Waker};

use zipfast::map::{
    CoderKind, MapBuilder, MapEnd, MapError, MapFormat, MapMethod, MapOptions, MemberMap,
    OutputMapping,
};
use zipfast::progressive::{
    ProgressiveResult, RangeRead, RangeSource, SourceId, SourceInfo, SourceLength, VolumeAnswer,
    VolumeRequest, VolumeSource,
};

use crate::error::{OpenError, invalid, unsupported};
use crate::layout::{Chunk, MemberLayout};
use crate::source::ByteSource;
use crate::volume::Volume;

/// Bytes fetched per request from the map's reads.
const FETCH: u64 = 256 * 1024;

#[derive(Default)]
struct State {
    lengths: Vec<u64>,
    /// Per volume: fetched runs, keyed by start offset.
    runs: Vec<BTreeMap<u64, Vec<u8>>>,
    /// The read the map is parked on.
    wanted: Option<(u32, u64, usize)>,
    waker: Option<Waker>,
}

type Shared = Arc<Mutex<State>>;

struct Volumes(Shared);

struct Range {
    index: u32,
    shared: Shared,
}

impl VolumeSource for Volumes {
    fn volume(
        &mut self,
        request: &VolumeRequest,
        _cx: &mut Context<'_>,
    ) -> ProgressiveResult<VolumeAnswer> {
        let known = self.0.lock().map(|s| s.lengths.len()).unwrap_or(0);
        if (request.index as usize) < known {
            Ok(VolumeAnswer::Ready(Box::new(Range {
                index: request.index,
                shared: self.0.clone(),
            })))
        } else {
            Ok(VolumeAnswer::Missing)
        }
    }
}

impl RangeSource for Range {
    fn info(&self) -> SourceInfo {
        let length = self
            .shared
            .lock()
            .map(|s| s.lengths[self.index as usize])
            .unwrap_or(0);
        SourceInfo {
            id: SourceId(u128::from(self.index)),
            generation: 0,
            extent: length,
            length: SourceLength::Final(length),
        }
    }

    fn read_at(
        &mut self,
        offset: u64,
        buf: &mut [u8],
        cx: &mut Context<'_>,
    ) -> ProgressiveResult<RangeRead> {
        let mut state = self.shared.lock().expect("sevenz map state");
        let runs = &state.runs[self.index as usize];
        if let Some((start, bytes)) = runs.range(..=offset).next_back() {
            let at = usize::try_from(offset - start).unwrap_or(usize::MAX);
            if at < bytes.len() {
                let count = buf.len().min(bytes.len() - at);
                buf[..count].copy_from_slice(&bytes[at..at + count]);
                return Ok(RangeRead::Filled { count });
            }
        }
        state.wanted = Some((self.index, offset, buf.len()));
        state.waker = Some(cx.waker().clone());
        Ok(RangeRead::NotYet)
    }

    fn backing_files(&self) -> &[std::fs::File] {
        &[]
    }
}

struct Flag(AtomicBool);

impl Wake for Flag {
    fn wake(self: Arc<Self>) {
        self.0.store(true, Ordering::SeqCst);
    }
}

/// Map the release's 7z volumes (in order) and turn its members into layouts.
pub(crate) async fn map<S: ByteSource>(
    volumes: &[Arc<Volume<S>>],
    lengths: &[u64],
    first_name: &str,
) -> Result<Vec<MemberLayout>, OpenError> {
    let shared: Shared = Arc::new(Mutex::new(State {
        lengths: lengths.to_vec(),
        runs: vec![BTreeMap::new(); lengths.len()],
        wanted: None,
        waker: None,
    }));
    let mut builder = MapBuilder::new(
        Box::new(Volumes(shared.clone())),
        MapOptions::new(first_name),
    );
    let flag = Arc::new(Flag(AtomicBool::new(false)));
    let waker = Waker::from(flag);
    let mut cx = Context::from_waker(&waker);
    let map = loop {
        match builder.poll_map(&mut cx) {
            Poll::Ready(result) => break result.map_err(map_error)?,
            Poll::Pending => {
                let wanted = {
                    let mut state = shared.lock().expect("sevenz map state");
                    state.wanted.take()
                };
                let Some((index, offset, _)) = wanted else {
                    return Err(invalid("7z header walk stalled without a read"));
                };
                let length = lengths[index as usize];
                let count = FETCH.min(length.saturating_sub(offset));
                if count == 0 {
                    return Err(invalid("7z header read lies past its volume"));
                }
                let mut bytes = vec![0u8; usize::try_from(count).unwrap_or(0)];
                volumes[index as usize]
                    .read_at(offset, &mut bytes)
                    .await
                    .map_err(OpenError::from)?;
                let waker = {
                    let mut state = shared.lock().expect("sevenz map state");
                    state.runs[index as usize].insert(offset, bytes);
                    state.waker.take()
                };
                if let Some(waker) = waker {
                    waker.wake();
                }
            }
        }
    };
    members(&map)
}

fn map_error(error: MapError) -> OpenError {
    match error {
        MapError::NotArchive => invalid("7z signature header is missing or corrupt"),
        MapError::PasswordRequired | MapError::WrongPassword => {
            unsupported("7z archive is encrypted")
        }
        other => invalid(format!("7z header is damaged or incomplete: {other:?}")),
    }
}

fn members(map: &MemberMap) -> Result<Vec<MemberLayout>, OpenError> {
    if map.format != MapFormat::SevenZip {
        return Err(invalid("release is not a 7z archive"));
    }
    if map.header_encrypted {
        return Err(unsupported("7z archive is encrypted"));
    }
    match &map.end {
        MapEnd::Complete => {}
        MapEnd::HeaderUnavailable { volume, .. } => {
            return Err(invalid(format!(
                "7z set is incomplete: its header needs volume {}",
                volume + 1
            )));
        }
        other => {
            return Err(invalid(format!(
                "7z header is damaged or incomplete: {other:?}"
            )));
        }
    }

    let mut out = Vec::new();
    for member in &map.members {
        let size = member.unpacked_size.unwrap_or(0);
        if member.is_dir || size == 0 {
            continue;
        }
        let name = member
            .name
            .clone()
            .ok_or_else(|| invalid("7z member name does not decode"))?;
        if member.encrypted || member.cipher.is_some() {
            return Err(unsupported(format!("7z member {name:?} is encrypted")));
        }
        if member.method != MapMethod::Stored || member.mapping != OutputMapping::Direct {
            let coders = member
                .folder
                .as_ref()
                .and_then(|slot| map.folders.get(slot.index as usize))
                .map(|folder| {
                    folder
                        .coders
                        .iter()
                        .map(|coder| coder_name(&coder.kind))
                        .collect::<Vec<_>>()
                        .join("+")
                })
                .unwrap_or_default();
            return Err(unsupported(format!(
                "7z member {name:?} is compressed or uses an unsupported coder ({coders})"
            )));
        }
        let mut chunks = Vec::with_capacity(member.pieces.len());
        let mut total = 0u64;
        for piece in &member.pieces {
            let len = piece.packed.end - piece.packed.start;
            total = total
                .checked_add(len)
                .ok_or_else(|| invalid("7z member length overflows"))?;
            chunks.push(Chunk {
                volume: piece.volume as usize,
                data_start: piece.packed.start,
                len,
                iv: None,
            });
        }
        if total != size {
            return Err(invalid(format!(
                "7z member {name:?} is {size} bytes but its stored ranges hold {total}"
            )));
        }
        out.push(MemberLayout { name, size, chunks });
    }
    if out.is_empty() {
        return Err(invalid("7z archive has no non-empty file"));
    }
    Ok(out)
}

fn coder_name(kind: &CoderKind) -> String {
    format!("{kind:?}")
}
