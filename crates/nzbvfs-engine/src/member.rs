//! One seekable member: a flat byte space over chunks in one or more volumes.

use std::sync::{Arc, OnceLock};

use crate::error::ReadError;
use crate::layout::{Chunk, MemberLayout};
use crate::prewarm::{MemberKey, Prewarmer};
use crate::probe::ProbeStore;
use crate::rar5_crypt::{self, BLOCK};
use crate::source::ByteSource;
use crate::volume::Volume;

pub struct Member<S: ByteSource> {
    layout: MemberLayout,
    volumes: Vec<Arc<Volume<S>>>,
    /// The data key for chunks that carry an IV.
    key: Option<[u8; 32]>,
    /// The probe cache and this member's key in it, once attached.
    probe: OnceLock<(Arc<ProbeStore>, String)>,
    /// The engine's re-check queue and this member's release id, once attached.
    suspect: OnceLock<(Arc<crate::suspect::RecheckQueue>, String)>,
    /// The next-member pre-warm and this member's key in it, once attached.
    prewarm: OnceLock<(Prewarmer, MemberKey)>,
}

impl<S: ByteSource> Member<S> {
    /// The repair session of the volume called `name`, when it has one.
    pub(crate) fn repair_session(
        &self,
        name: &str,
    ) -> Option<Arc<crate::recovery::RepairSession<S>>> {
        self.volumes
            .iter()
            .find(|volume| volume.name == name)?
            .repair_session()
    }

    pub(crate) fn new(
        layout: MemberLayout,
        volumes: Vec<Arc<Volume<S>>>,
        key: Option<[u8; 32]>,
    ) -> Self {
        Member {
            layout,
            volumes,
            key,
            probe: OnceLock::new(),
            suspect: OnceLock::new(),
            prewarm: OnceLock::new(),
        }
    }

    /// Serve reads inside the stored probe ranges from `store` under `key`.
    pub(crate) fn attach_probe(&self, store: Arc<ProbeStore>, key: String) {
        let _ = self.probe.set((store, key));
    }

    /// Queue the release for a full re-check when a read proves it incomplete.
    pub(crate) fn attach_recheck(&self, queue: Arc<crate::suspect::RecheckQueue>, release: String) {
        let _ = self.suspect.set((queue, release));
    }

    /// Pre-warm the member after this one while it is being streamed.
    pub(crate) fn attach_prewarm(&self, prewarmer: Prewarmer, key: MemberKey) {
        let _ = self.prewarm.set((prewarmer, key));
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

    /// Drop the readahead this member's volumes still have queued, when the
    /// last handle reading it closes. Players and *arr apps open, probe and
    /// close often; without this a closed member's queue keeps taking
    /// round-robin turns from live streams (WI-4442). Reads still work and
    /// start a fresh run.
    pub fn stop_prefetch(&self) {
        if let Some((prewarmer, key)) = self.prewarm.get() {
            prewarmer.stream_stopped(key);
        }
        for volume in &self.volumes {
            volume.stop_prefetch();
        }
    }

    /// Rank the speculative fetches of this member's volumes (WI-6419):
    /// `speculation` is asked as each fetch starts. `key` names the reader:
    /// volumes shared by several keys take the best of their answers.
    pub fn set_speculation(&self, key: &str, speculation: crate::prefetch::Speculation) {
        for volume in &self.volumes {
            volume.set_speculation(key, speculation.clone());
        }
    }

    /// Read up to `buf.len()` bytes at `offset`, stopping at the member end.
    ///
    /// The mapping is flat: chunk `n` starts where chunk `n-1` ended, and a
    /// read that crosses that boundary continues in the next volume without
    /// the caller knowing. Every byte is copied from the article whose
    /// `=ypart` extent covers it.
    pub async fn read_at(&self, offset: u64, buf: &mut [u8]) -> Result<usize, ReadError> {
        if buf.is_empty() || offset >= self.layout.size {
            return Ok(0);
        }
        // A read inside a range a probe pass stored at intake needs no
        // article at all (WI-4498).
        if let Some((store, key)) = self.probe.get() {
            let want = (self.layout.size - offset).min(buf.len() as u64) as usize;
            if store.read(key, offset, &mut buf[..want]) {
                return Ok(want);
            }
        }
        let result = self.read_uncached(offset, buf).await;
        if let (Ok(read), Some((prewarmer, key))) = (&result, self.prewarm.get()) {
            prewarmer.note_read(key, offset, *read as u64);
        }
        if let (Err(error), Some((queue, release))) = (&result, self.suspect.get())
            && crate::suspect::is_suspect_failure(error)
        {
            queue.request(release);
        }
        result
    }

    /// [`Member::read_at`] without the probe cache: always reads articles.
    pub(crate) async fn read_uncached(
        &self,
        offset: u64,
        buf: &mut [u8],
    ) -> Result<usize, ReadError> {
        self.read_chunks(offset, buf, false).await
    }

    /// The pre-warm read (WI-4491): reads like [`Self::read_uncached`], but
    /// it neither counts as stream activity nor starts any readahead (see
    /// [`Volume::read_span`]).
    pub(crate) async fn read_warm(&self, offset: u64, buf: &mut [u8]) -> Result<usize, ReadError> {
        self.read_chunks(offset, buf, true).await
    }

    async fn read_chunks(
        &self,
        offset: u64,
        buf: &mut [u8],
        warm: bool,
    ) -> Result<usize, ReadError> {
        if buf.is_empty() {
            return Ok(0);
        }
        if offset >= self.layout.size {
            return Ok(0);
        }
        // A stream is reading: the playability auditor pauses for a while.
        if !warm {
            crate::audit::READ_ACTIVITY.touch(crate::audit::now_millis());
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
            match chunk.iv {
                None => volume.read_span(volume_offset, room, warm).await?,
                Some(iv) => {
                    self.read_sealed(volume, chunk, &iv, within, room, warm)
                        .await?
                }
            }
            done += take;
            at += take as u64;
        }
        Ok(done)
    }

    /// Fill `room` with plaintext from `within` bytes into an encrypted chunk.
    ///
    /// Only the 16-byte blocks the read covers are fetched and decrypted, plus
    /// the ciphertext block before them as the CBC chaining value (the chunk's
    /// IV when the read starts in its first block). The cost is O(read), not
    /// O(offset).
    async fn read_sealed(
        &self,
        volume: &Volume<S>,
        chunk: &Chunk,
        iv: &[u8; 16],
        within: u64,
        room: &mut [u8],
        warm: bool,
    ) -> Result<(), ReadError> {
        let key = self.key.as_ref().ok_or_else(|| ReadError::InvalidLayout {
            detail: format!("member {:?} is encrypted but has no key", self.layout.name),
        })?;
        let overflow = || ReadError::InvalidLayout {
            detail: "encrypted chunk offset overflows".into(),
        };
        let first = within - within % BLOCK as u64;
        let end = within
            .checked_add(room.len() as u64)
            .and_then(rar5_crypt::align)
            .ok_or_else(overflow)?;
        let mut prev = *iv;
        if first > 0 {
            let at = chunk
                .data_start
                .checked_add(first - BLOCK as u64)
                .ok_or_else(overflow)?;
            volume.read_span(at, &mut prev, warm).await?;
        }
        let len = usize::try_from(end - first).map_err(|_| overflow())?;
        let mut sealed = vec![0u8; len];
        let at = chunk.data_start.checked_add(first).ok_or_else(overflow)?;
        volume.read_span(at, &mut sealed, warm).await?;
        rar5_crypt::decrypt(key, &prev, &mut sealed);
        let skip = usize::try_from(within - first).map_err(|_| overflow())?;
        let plain = sealed.get(skip..skip + room.len()).ok_or_else(overflow)?;
        room.copy_from_slice(plain);
        Ok(())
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

impl<S: ByteSource> crate::probe::Reader for Member<S> {
    async fn read(&self, offset: u64, buf: &mut [u8]) -> std::io::Result<usize> {
        self.read_uncached(offset, buf)
            .await
            .map_err(std::io::Error::other)
    }
}
