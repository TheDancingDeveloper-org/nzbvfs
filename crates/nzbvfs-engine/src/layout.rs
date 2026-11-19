//! The stored form of an open release.
//!
//! A layout is what the catalogue keeps: member names and sizes, the volume
//! each chunk lives in, and the NZB segments of every volume. It contains no
//! fetched data and no live handles, so a restart can reconstruct a member and
//! read it without touching NNTP until the first byte is actually wanted.

use serde::{Deserialize, Serialize};

use crate::error::{OpenError, invalid};
use crate::recovery::ParityLayout;

/// Version 2 added [`Layout::crypt`] and [`Chunk::iv`]. A version 1 layout
/// still loads: it can carry neither, so it describes a plain release.
pub const LAYOUT_VERSION: u32 = 2;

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
    /// Member bytes this chunk holds. An encrypted chunk's ciphertext runs on
    /// to the next 16-byte boundary past `len`.
    pub len: u64,
    /// The CBC chaining value for the chunk's first block when its data is
    /// encrypted: the first volume's record IV, then the previous volume's
    /// last ciphertext block (RAR's CBC stream runs on across volumes).
    /// Requires [`Layout::crypt`].
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub iv: Option<[u8; 16]>,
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
    /// The derived key for encrypted member data. Stored so a reopen needs
    /// neither the NZB nor the password.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub crypt: Option<Crypt>,
}

/// An encrypted release's data key, and the KDF inputs it was derived from.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Crypt {
    /// AES-256 key.
    pub key: [u8; 32],
    /// Log2 of the PBKDF2 iteration count.
    pub kdf_count: u8,
    pub salt: [u8; 16],
}

impl std::fmt::Debug for Crypt {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Crypt")
            .field("key", &"<redacted>")
            .field("kdf_count", &self.kdf_count)
            .finish_non_exhaustive()
    }
}

impl Layout {
    pub fn new(container: Container) -> Self {
        Layout {
            version: LAYOUT_VERSION,
            container,
            members: Vec::new(),
            volumes: Vec::new(),
            parity: None,
            crypt: None,
        }
    }

    /// The size invariant the design requires: a member's size is exactly the
    /// sum of its chunk lengths, and every chunk lies inside its volume.
    pub fn validate(&self) -> Result<(), OpenError> {
        if !(1..=LAYOUT_VERSION).contains(&self.version) {
            return Err(invalid(format!(
                "layout version {} is not 1..={LAYOUT_VERSION}",
                self.version
            )));
        }
        if self.version < 2 && self.crypt.is_some() {
            return Err(invalid("a version 1 layout cannot carry a key"));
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
                let end = if chunk.iv.is_some() {
                    if self.crypt.is_none() {
                        return Err(invalid(format!(
                            "member {:?} has an encrypted chunk but the layout has no key",
                            member.name
                        )));
                    }
                    end.checked_add(15)
                        .map(|n| n & !15)
                        .ok_or_else(|| invalid("chunk end overflows u64"))?
                } else {
                    end
                };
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
