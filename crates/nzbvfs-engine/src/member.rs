//! One seekable member: a flat byte space over chunks in one or more volumes.

use std::sync::Arc;

use crate::error::ReadError;
use crate::layout::MemberLayout;
use crate::source::ByteSource;
use crate::volume::Volume;

pub struct Member<S: ByteSource> {
    layout: MemberLayout,
    volumes: Vec<Arc<Volume<S>>>,
}

impl<S: ByteSource> Member<S> {
    pub(crate) fn new(layout: MemberLayout, volumes: Vec<Arc<Volume<S>>>) -> Self {
        Member { layout, volumes }
    }

    pub fn name(&self) -> &str {
        &self.layout.name
    }

    pub fn size(&self) -> u64 {
        self.layout.size
    }

    pub fn layout(&self) -> &MemberLayout {
        &self.layout
    }

    /// Read up to `buf.len()` bytes at `offset`, stopping at the member end.
    ///
    /// The mapping is flat: chunk `n` starts where chunk `n-1` ended, and a
    /// read that crosses that boundary continues in the next volume without
    /// the caller knowing. Every byte is copied from the article whose
    /// `=ypart` extent covers it.
    pub async fn read_at(&self, offset: u64, buf: &mut [u8]) -> Result<usize, ReadError> {
        if buf.is_empty() {
            return Ok(0);
        }
        if offset >= self.layout.size {
            return Ok(0);
        }
        let want = (self.layout.size - offset).min(buf.len() as u64);
        let want = usize::try_from(want).map_err(|_| ReadError::OutOfRange {
            offset,
            len: buf.len() as u64,
            size: self.layout.size,
        })?;
        let mut done = 0usize;
        let mut at = offset;
        while done < want {
            let (chunk_index, within, take) = self.chunk_for(at, want - done)?;
            let chunk =
                self.layout
                    .chunks
                    .get(chunk_index)
                    .ok_or_else(|| ReadError::InvalidLayout {
                        detail: format!("member {:?} has no chunk {chunk_index}", self.layout.name),
                    })?;
            let volume =
                self.volumes
                    .get(chunk.volume)
                    .ok_or_else(|| ReadError::InvalidLayout {
                        detail: format!(
                            "member {:?} chunk {chunk_index} names missing volume {}",
                            self.layout.name, chunk.volume
                        ),
                    })?;
            let volume_offset =
                chunk
                    .data_start
                    .checked_add(within)
                    .ok_or_else(|| ReadError::InvalidLayout {
                        detail: "chunk offset overflows".into(),
                    })?;
            let room = buf
                .get_mut(done..done + take)
                .ok_or_else(|| ReadError::InvalidLayout {
                    detail: "read buffer is too short".into(),
                })?;
            volume.read_at(volume_offset, room).await?;
            done += take;
            at += take as u64;
        }
        Ok(done)
    }

    /// Return `(chunk index, offset inside the chunk, bytes to take)`.
    fn chunk_for(&self, offset: u64, remaining: usize) -> Result<(usize, u64, usize), ReadError> {
        let mut start = 0u64;
        for (index, chunk) in self.layout.chunks.iter().enumerate() {
            let end = start
                .checked_add(chunk.len)
                .ok_or_else(|| ReadError::InvalidLayout {
                    detail: "chunk end overflows".into(),
                })?;
            if offset < end {
                let within = offset.saturating_sub(start);
                let take = chunk.len.saturating_sub(within).min(remaining as u64);
                let take = usize::try_from(take).map_err(|_| ReadError::InvalidLayout {
                    detail: "chunk read does not fit usize".into(),
                })?;
                if take == 0 {
                    return Err(ReadError::InvalidLayout {
                        detail: format!(
                            "member {:?} offset {offset} falls in a zero-length chunk",
                            self.layout.name
                        ),
                    });
                }
                return Ok((index, within, take));
            }
            start = end;
        }
        Err(ReadError::OutOfRange {
            offset,
            len: remaining as u64,
            size: self.layout.size,
        })
    }
}
