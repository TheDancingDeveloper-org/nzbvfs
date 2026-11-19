//! The stored form of an open release.
//!
//! A layout is what the catalogue keeps: member names and sizes, the volume
//! each chunk lives in, and the NZB segments of every volume. It contains no
//! fetched data and no live handles, so a restart can reconstruct a member and
//! read it without touching NNTP until the first byte is actually wanted.

use serde::{Deserialize, Serialize};

use crate::error::{OpenError, invalid};
use crate::recovery::ParityLayout;

pub const LAYOUT_VERSION: u32 = 1;

/// The container the member came out of.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Container {
    Rar4,
    Rar5,
    SevenZip,
    Plain,
}

impl Container {
    pub fn as_str(self) -> &'static str {
        match self {
            Container::Rar4 => "rar4",
            Container::Rar5 => "rar5",
            Container::SevenZip => "7z",
            Container::Plain => "plain",
        }
    }
}

/// One posted volume (or the one plain file) and its NZB segments in order.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct VolumeLayout {
    pub name: String,
    /// The volume's length as the yEnc extents give it.
    pub length: u64,
    pub segments: Vec<SegmentRef>,
}

/// One NZB segment, as it sits in the volume.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct SegmentRef {
    /// Canonical `<local@host>`.
    pub message_id: String,
    pub number: u32,
    /// The NZB's encoded-size hint.
    pub encoded_bytes: u64,
}

/// A contiguous run of member bytes stored in one volume.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Chunk {
    /// Index into [`Layout::volumes`].
    pub volume: usize,
    /// Absolute offset of the member's data inside the volume.
    pub data_start: u64,
    pub len: u64,
}

/// One inner file, and where its bytes come from.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct MemberLayout {
    pub name: String,
    pub size: u64,
    pub chunks: Vec<Chunk>,
}

/// Everything needed to reopen a release without NNTP.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Layout {
    pub version: u32,
    pub container: Container,
    pub members: Vec<MemberLayout>,
    pub volumes: Vec<VolumeLayout>,
    /// The release's PAR2 recovery set, when it has one. Absent for a release
    /// with no parity, which is why a reopen needs no NNTP to keep repairing.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parity: Option<ParityLayout>,
}

impl Layout {
    pub fn new(container: Container) -> Self {
        Layout {
            version: LAYOUT_VERSION,
            container,
            members: Vec::new(),
            volumes: Vec::new(),
            parity: None,
        }
    }

    /// The size invariant the design requires: a member's size is exactly the
    /// sum of its chunk lengths, and every chunk lies inside its volume.
    pub fn validate(&self) -> Result<(), OpenError> {
        if self.version != LAYOUT_VERSION {
            return Err(invalid(format!(
                "layout version {} is not {LAYOUT_VERSION}",
                self.version
            )));
        }
        if self.members.is_empty() {
            return Err(invalid("layout has no members"));
        }
        if self.volumes.is_empty() {
            return Err(invalid("layout has no volumes"));
        }
        for volume in &self.volumes {
            if volume.segments.is_empty() {
                return Err(invalid(format!("volume {:?} has no segments", volume.name)));
            }
        }
        for member in &self.members {
            let mut sum = 0u64;
            for chunk in &member.chunks {
                let volume = self.volumes.get(chunk.volume).ok_or_else(|| {
                    invalid(format!(
                        "member {:?} names volume {} but the layout has {}",
                        member.name,
                        chunk.volume,
                        self.volumes.len()
                    ))
                })?;
                let end = chunk
                    .data_start
                    .checked_add(chunk.len)
                    .ok_or_else(|| invalid("chunk end overflows u64"))?;
                if end > volume.length {
                    return Err(invalid(format!(
                        "member {:?} chunk {}..{} runs past volume {:?} ({} bytes)",
                        member.name, chunk.data_start, end, volume.name, volume.length
                    )));
                }
                sum = sum
                    .checked_add(chunk.len)
                    .ok_or_else(|| invalid("member size overflows u64"))?;
            }
            if sum != member.size {
                return Err(OpenError::SizeMismatch {
                    expected: member.size,
                    got: sum,
                    detail: format!("member {:?} chunks do not sum to its size", member.name),
                });
            }
        }
        Ok(())
    }

    pub fn to_json(&self) -> Result<String, OpenError> {
        self.validate()?;
        serde_json::to_string(self).map_err(|error| invalid(format!("serialise layout: {error}")))
    }

    pub fn from_json(text: &str) -> Result<Self, OpenError> {
        let layout: Layout = serde_json::from_str(text)
            .map_err(|error| invalid(format!("parse stored layout: {error}")))?;
        layout.validate()?;
        Ok(layout)
    }
}
