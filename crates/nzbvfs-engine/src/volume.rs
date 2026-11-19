//! One posted volume, read by absolute byte offset.
//!
//! The volume knows its NZB segments in order but, deliberately, not every
//! article's yEnc extents: fetching all of them at open would download the
//! release. It probes the first and last article (which validate the volume's
//! begin and end), estimates the article covering a requested offset from the
//! NZB's encoded sizes, fetches it, and keeps the learned span. Sequential
//! reads and seeks inside a volume converge in a fetch or two.

use std::collections::BTreeMap;
use std::collections::HashMap;
use std::sync::{Arc, Mutex, OnceLock};

use crate::error::{OpenError, ReadError, invalid};
use crate::layout::{SegmentRef, VolumeLayout};
use crate::recovery::{RepairFailure, RepairSession};
use crate::source::{ByteSource, Decoded, MessageId, SizeHint};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Span {
    pub begin: u64,
    pub end: u64,
}

impl Span {
    fn len(self) -> u64 {
        self.end.saturating_sub(self.begin)
    }
}

struct State {
    length: u64,
    spans: BTreeMap<usize, Span>,
    ratio: Option<f64>,
}

pub(crate) struct Volume<S: ByteSource> {
    pub name: String,
    pub segments: Vec<SegmentRef>,
    source: Arc<S>,
    total_encoded: u64,
    state: Mutex<State>,
    repair: OnceLock<Arc<RepairSession<S>>>,
    /// Articles this volume repaired itself. The durable cache is the sink in
    /// production, but a read of the volume that follows a repair must not
    /// repair the same article again when no cache is configured.
    repaired: Arc<Mutex<HashMap<usize, Decoded>>>,
}

impl<S: ByteSource> Volume<S> {
    pub fn new(name: String, segments: Vec<SegmentRef>, source: Arc<S>) -> Result<Self, OpenError> {
        if segments.is_empty() {
            return Err(invalid(format!("volume {name:?} has no segments")));
        }
        let total_encoded = segments.iter().fold(0u64, |total, segment| {
            total.saturating_add(segment.encoded_bytes)
        });
        Ok(Volume {
            name,
            segments,
            source,
            total_encoded,
            state: Mutex::new(State {
                length: 0,
                spans: BTreeMap::new(),
                ratio: None,
            }),
            repair: OnceLock::new(),
            repaired: Arc::new(Mutex::new(HashMap::new())),
        })
    }

    /// Attach the release's repair session. Called once, after the layout and
    /// the parity set are both known; a volume with no session behaves exactly
    /// as it did before repair existed.
    pub fn attach_repair(&self, session: Arc<RepairSession<S>>) {
        let _ = self.repair.set(session);
    }

    pub fn from_layout(layout: &VolumeLayout, source: Arc<S>) -> Result<Self, OpenError> {
        let volume = Self::new(layout.name.clone(), layout.segments.clone(), source)?;
        volume
            .set_length(layout.length)
            .map_err(|error| invalid(error.to_string()))?;
        Ok(volume)
    }

    pub fn set_length(&self, length: u64) -> Result<(), ReadError> {
        let mut state = self.lock_state()?;
        if state.length != 0 && state.length != length {
            return Err(ReadError::InvalidLayout {
                detail: format!(
                    "volume {:?} length was {} and cannot become {length}",
                    self.name, state.length
                ),
            });
        }
        state.length = length;
        Ok(())
    }

    pub fn length(&self) -> Result<u64, ReadError> {
        Ok(self.lock_state()?.length)
    }

    pub fn layout(&self) -> Result<VolumeLayout, ReadError> {
        Ok(VolumeLayout {
            name: self.name.clone(),
            length: self.lock_state()?.length,
            segments: self.segments.clone(),
        })
    }

    fn lock_state(&self) -> Result<std::sync::MutexGuard<'_, State>, ReadError> {
        self.state.lock().map_err(|_| ReadError::InvalidLayout {
            detail: format!("volume {:?} state is poisoned", self.name),
        })
    }

    /// Fetch the first and last article. The first must start at byte 0 and
    /// the last defines the volume's length; both come from `=ypart`, never
    /// from a `=ybegin size` that can be random.
    pub async fn init(&self) -> Result<(Span, Span), OpenError> {
        let first_index = 0usize;
        let last_index = self.segments.len().saturating_sub(1);
        let (first, _) = self.fetch_index(first_index).await?;
        let (last, _) = self.fetch_index(last_index).await?;
        if first.begin != 0 {
            return Err(invalid(format!(
                "volume {:?} first article begins at {} rather than 0",
                self.name, first.begin
            )));
        }
        if last.end == 0 || last.end < first.end {
            return Err(invalid(format!(
                "volume {:?} last article ends at {} before the first ends at {}",
                self.name, last.end, first.end
            )));
        }
        {
            let mut state = self.lock_state()?;
            state.length = last.end;
        }
        Ok((first, last))
    }

    /// Read `buf.len()` bytes at `offset`. Every byte comes from an article's
    /// authoritative `=ypart` extent.
    pub async fn read_at(&self, mut offset: u64, buf: &mut [u8]) -> Result<(), ReadError> {
        if buf.is_empty() {
            return Ok(());
        }
        let length = self.length()?;
        let end = offset
            .checked_add(buf.len() as u64)
            .filter(|end| *end <= length)
            .ok_or(ReadError::OutOfRange {
                offset,
                len: buf.len() as u64,
                size: length,
            })?;
        let mut filled = 0usize;
        while offset < end {
            let (index, span, decoded) = self.locate(offset).await?;
            let from = offset.max(span.begin);
            let to = end.min(span.end);
            if to <= from {
                return Err(ReadError::InvalidLayout {
                    detail: format!(
                        "volume {:?} article {index} extent {}..{} does not cover offset {offset}",
                        self.name, span.begin, span.end
                    ),
                });
            }
            let from_in_article =
                usize::try_from(from - span.begin).map_err(|_| ReadError::InvalidLayout {
                    detail: "article offset does not fit usize".into(),
                })?;
            let count = usize::try_from(to - from).map_err(|_| ReadError::InvalidLayout {
                detail: "read length does not fit usize".into(),
            })?;
            let article_end =
                from_in_article
                    .checked_add(count)
                    .ok_or_else(|| ReadError::InvalidLayout {
                        detail: "article span overflows".into(),
                    })?;
            let bytes = decoded
                .data
                .get(from_in_article..article_end)
                .ok_or_else(|| ReadError::InvalidLayout {
                    detail: format!(
                        "article {index} of volume {:?} is shorter than its extent",
                        self.name
                    ),
                })?;
            let room_end = filled
                .checked_add(count)
                .ok_or_else(|| ReadError::InvalidLayout {
                    detail: "read buffer overflows".into(),
                })?;
            let room = buf
                .get_mut(filled..room_end)
                .ok_or_else(|| ReadError::InvalidLayout {
                    detail: "read buffer is too short".into(),
                })?;
            room.copy_from_slice(bytes);
            filled = room_end;
            offset = to;
        }
        Ok(())
    }

    /// A prefix of the volume, up to `max` bytes. Used for the archive headers.
    pub async fn prefix(&self, max: usize) -> Result<Vec<u8>, OpenError> {
        let length = self.length().map_err(OpenError::from)?;
        let want = u64::try_from(max).unwrap_or(u64::MAX).min(length);
        let want = usize::try_from(want).map_err(|_| OpenError::InvalidLayout {
            detail: "prefix does not fit usize".into(),
        })?;
        let mut out = vec![0u8; want];
        self.read_at(0, &mut out).await.map_err(OpenError::from)?;
        Ok(out)
    }

    /// The last `max` bytes of the volume, assembled from whole articles.
    pub async fn tail(&self, max: usize) -> Result<(u64, Vec<u8>), OpenError> {
        if self.segments.is_empty() {
            return Err(invalid(format!("volume {:?} has no segments", self.name)));
        }
        let mut decoded_articles = Vec::new();
        let mut total = 0usize;
        let mut index = self.segments.len();
        while index > 0 {
            index -= 1;
            let (span, decoded) = self.fetch_index(index).await?;
            total = total.saturating_add(decoded.data.len());
            decoded_articles.push((span, decoded));
            if span.begin == 0 || total >= max {
                break;
            }
        }
        decoded_articles.reverse();
        let start = decoded_articles
            .first()
            .map(|(span, _)| span.begin)
            .unwrap_or(0);
        let total: usize = decoded_articles
            .iter()
            .map(|(_, decoded)| decoded.data.len())
            .sum();
        let skip = total.saturating_sub(max);
        let mut out = Vec::with_capacity(total.saturating_sub(skip));
        for (_, decoded) in decoded_articles {
            out.extend_from_slice(&decoded.data);
        }
        if skip > 0 && skip < out.len() {
            out.drain(..skip);
        } else if skip >= out.len() {
            out.clear();
        }
        Ok((start.saturating_add(skip as u64), out))
    }

    async fn fetch_index(&self, index: usize) -> Result<(Span, Decoded), OpenError> {
        let segment = self
            .segments
            .get(index)
            .ok_or_else(|| OpenError::InvalidLayout {
                detail: format!("volume {:?} has no segment {index}", self.name),
            })?;
        let id = MessageId::parse(&segment.message_id).map_err(|error| OpenError::Nzb {
            detail: format!("stored message-id {:?}: {error}", segment.message_id),
        })?;
        let decoded = self
            .source
            .fetch(&id, SizeHint::encoded(segment.encoded_bytes))
            .await?;
        if decoded.end <= decoded.begin {
            return Err(invalid(format!(
                "volume {:?} article {index} has extent {}..{}",
                self.name, decoded.begin, decoded.end
            )));
        }
        if decoded.data.len() as u64 != decoded.end.saturating_sub(decoded.begin) {
            return Err(invalid(format!(
                "volume {:?} article {index} carries {} bytes for extent {}..{}",
                self.name,
                decoded.data.len(),
                decoded.begin,
                decoded.end
            )));
        }
        let span = Span {
            begin: decoded.begin,
            end: decoded.end,
        };
        {
            let mut state = self.lock_state().map_err(OpenError::from)?;
            state.spans.insert(index, span);
            let known_len: u64 = state.spans.values().map(|span| span.len()).sum();
            let known_encoded: u64 = state
                .spans
                .keys()
                .filter_map(|index| self.segments.get(*index))
                .fold(0u64, |total, segment| {
                    total.saturating_add(segment.encoded_bytes)
                });
            if known_encoded > 0 && known_len > 0 {
                state.ratio = Some(known_len as f64 / known_encoded as f64);
            }
        }
        Ok((span, decoded))
    }

    /// Fetch one article, repairing it when it is missing or corrupt and the
    /// release has a PAR2 set with parity to spend.
    ///
    /// The repair runs as its own task and the read waits at most
    /// `session.deadline()`. A timed-out repair keeps running and writes
    /// through the sink, so the retry finds the article in the cache.
    async fn fetch_with_repair(&self, index: usize) -> Result<(Span, Decoded), ReadError> {
        if let Some(decoded) = self
            .repaired
            .lock()
            .map_err(|_| ReadError::InvalidLayout {
                detail: format!("volume {:?} repaired map is poisoned", self.name),
            })?
            .get(&index)
            .cloned()
        {
            return Ok((
                Span {
                    begin: decoded.begin,
                    end: decoded.end,
                },
                decoded,
            ));
        }
        let error = match self.fetch_index(index).await {
            Ok(article) => return Ok(article),
            Err(OpenError::Article(
                error @ (crate::source::ArticleError::Missing { .. }
                | crate::source::ArticleError::Corrupt { .. }),
            )) => error,
            Err(other) => return Err(other.into()),
        };
        let Some(session) = self.repair.get().cloned() else {
            return Err(ReadError::Article(error));
        };
        let id = self
            .segments
            .get(index)
            .map(|segment| segment.message_id.clone())
            .unwrap_or_default();
        let name = self.name.clone();
        let deadline = session.deadline();
        let counters = session.counters().clone();
        let repaired = self.repaired.clone();
        let mut task = tokio::spawn(async move {
            let outcome = session.repair(name, index).await;
            if let (Ok(outcome), Ok(mut map)) = (&outcome, repaired.lock()) {
                map.insert(index, outcome.decoded.clone());
            }
            outcome
        });
        match tokio::time::timeout(deadline, &mut task).await {
            Ok(Ok(Ok(outcome))) => Ok((
                Span {
                    begin: outcome.decoded.begin,
                    end: outcome.decoded.end,
                },
                outcome.decoded,
            )),
            Ok(Ok(Err(RepairFailure::Busy))) => Err(ReadError::RepairPending { id }),
            Ok(Ok(Err(failure))) => Err(ReadError::Repair {
                detail: failure.to_string(),
            }),
            Ok(Err(join)) => Err(ReadError::Repair {
                detail: format!("repair task failed: {join}"),
            }),
            Err(_) => {
                counters.deadline_exceeded();
                Err(ReadError::RepairPending { id })
            }
        }
    }

    /// Find the article covering `offset`, learning spans until it does.
    ///
    /// The NZB's encoded sizes only estimate which article holds a byte. When
    /// the estimate is off, neighbouring articles are ordered by extent, so
    /// stepping one index toward the offset converges without re-guessing the
    /// same article forever (the failure mode at an article boundary).
    async fn locate(&self, offset: u64) -> Result<(usize, Span, Decoded), ReadError> {
        let known = {
            let state = self.lock_state()?;
            state
                .spans
                .iter()
                .find(|(_, span)| span.begin <= offset && offset < span.end)
                .map(|(index, _)| *index)
        };
        let mut index = known.unwrap_or(self.estimate_index(offset)?);
        let mut last_error = None;
        for _ in 0..self.segments.len().saturating_add(2) {
            let (span, decoded) = self.fetch_with_repair(index).await?;
            if span.begin <= offset && offset < span.end {
                return Ok((index, span, decoded));
            }
            last_error = Some(format!(
                "article {index} spans {}..{} and does not cover {offset}",
                span.begin, span.end
            ));
            let next = if span.end <= offset {
                index.checked_add(1)
            } else {
                index.checked_sub(1)
            };
            let Some(next) = next.filter(|next| *next < self.segments.len()) else {
                break;
            };
            index = next;
        }
        Err(ReadError::InvalidLayout {
            detail: last_error.unwrap_or_else(|| format!("could not locate offset {offset}")),
        })
    }

    fn estimate_index(&self, offset: u64) -> Result<usize, ReadError> {
        if self.segments.is_empty() {
            return Err(ReadError::InvalidLayout {
                detail: format!("volume {:?} has no segments", self.name),
            });
        }
        let ratio = {
            let state = self.lock_state()?;
            state.ratio.unwrap_or_else(|| {
                if self.total_encoded > 0 && state.length > 0 {
                    state.length as f64 / self.total_encoded as f64
                } else {
                    1.0
                }
            })
        }
        .max(f64::MIN_POSITIVE);
        let target = (offset as f64 / ratio) as u64;
        let mut seen = 0u64;
        for (index, segment) in self.segments.iter().enumerate() {
            seen = seen.saturating_add(segment.encoded_bytes.max(1));
            if seen > target {
                return Ok(index);
            }
        }
        Ok(self.segments.len() - 1)
    }
}
