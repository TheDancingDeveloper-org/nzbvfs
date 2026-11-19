//! The stored form of an open release.
//!
//! A layout is what the catalogue keeps: member names and sizes, the volume
//! each chunk lives in, and the NZB segments of every volume. It contains no
//! fetched data and no live handles, so a restart can reconstruct a member and
//! read it without touching NNTP until the first byte is actually wanted.

use serde::{Deserialize, Serialize};

use crate::error::{OpenError, invalid};
use crate::rar5_crypt;
use crate::recovery::ParityLayout;

/// Version 2 added [`Layout::crypt`] and [`Chunk::iv`]; version 3 stopped
/// storing the derived key with them. Older layouts still load: a version 1
/// layout describes a plain release, and a version 2 one has its key ignored
/// and re-derived by [`Layout::unlock`].
pub const LAYOUT_VERSION: u32 = 3;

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
    /// How an encrypted release's member data is keyed. Stored as the KDF
    /// inputs only: the key is derived in memory by [`Layout::unlock`], so a
    /// reopen needs no NNTP and no typed password, and nothing secret is kept
    /// at rest.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub crypt: Option<Crypt>,
}

/// An encrypted release's KDF inputs, and the key they derive once the layout
/// is unlocked.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Crypt {
    /// AES-256 key. Derived at open and again by [`Layout::unlock`] on a
    /// reopen, so it is never written to the catalogue.
    #[serde(skip)]
    pub key: Option<[u8; 32]>,
    /// Log2 of the PBKDF2 iteration count.
    pub kdf_count: u8,
    pub salt: [u8; 16],
    /// The archive's public password-check value, when its header carried
    /// one. It is not key material — every copy of the archive shows it — and
    /// it lets a reopen refuse a key that no longer matches.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub check: Option<[u8; 8]>,
}

/// The archive password a stored NZB carries, if any. A ready catalogue row
/// keeps both its layout and the NZB it was opened from, so an encrypted
/// release is unlocked from here rather than from a key kept at rest.
pub fn nzb_password(nzb_blob: &[u8]) -> Option<String> {
    nzbvfs_nzb::Nzb::parse_bytes(nzb_blob)
        .ok()
        .and_then(|nzb| nzb.password().map(str::to_string))
}

impl std::fmt::Debug for Crypt {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Crypt")
            .field("key", &self.key.map(|_| "<redacted>"))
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

    /// The AES key, once the layout is unlocked. `None` for a plain release
    /// and for an encrypted one that has not been unlocked yet.
    pub fn key(&self) -> Option<[u8; 32]> {
        self.crypt.as_ref().and_then(|crypt| crypt.key)
    }

    /// Derive the AES key for an encrypted layout from the archive password,
    /// refusing one the stored check value rejects.
    ///
    /// The key is held only in memory: a stored layout carries the KDF inputs
    /// and the public check value, never the key itself. Unlocking twice is a
    /// no-op, so a caller may pass a layout that is already open.
    pub fn unlock(&mut self, password: Option<&str>) -> Result<(), OpenError> {
        let Some(crypt) = self.crypt.as_mut() else {
            return Ok(());
        };
        if crypt.key.is_some() {
            return Ok(());
        }
        let Some(password) = password else {
            return Err(invalid(
                "encrypted release has no password: the NZB carries no <meta type=\"password\">",
            ));
        };
        let keys = rar5_crypt::derive(password, &crypt.salt, crypt.kdf_count).ok_or_else(|| {
            invalid(format!(
                "RAR5 asks for 2^{} KDF iterations",
                crypt.kdf_count
            ))
        })?;
        if crypt
            .check
            .is_some_and(|check| !rar5_crypt::check_matches(&check, &keys.check))
        {
            return Err(invalid("RAR5 password does not match the archive"));
        }
        crypt.key = Some(keys.key);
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
