//! RAR4/RAR5 block walking: the data offset and length Atlas's `rar.rs` does
//! not expose.
//!
//! Atlas lists inner names, sizes and encryption. It does not tell a caller
//! where the packed bytes start. This walker does: it verifies each header's
//! CRC, rejects compressed entries (and RAR4 encryption) before any read, and
//! returns the first non-directory file block's `(data_start, data_len)`. For
//! RAR5 it checks the NZB's password, decrypts `-hp` headers, and returns the
//! member's key and IV with its data range. The same
//! primitives walk to the end-of-archive block so a volume's header length can
//! be checked against its yEnc extents.

use crate::error::{OpenError, invalid, mismatch, unsupported};
use crate::rar5_crypt::{self, BLOCK, Password};
use crate::source::ByteSource;
use crate::volume::Volume;

const MARK4: &[u8] = b"Rar!\x1a\x07\x00";
const MARK5: &[u8] = b"Rar!\x1a\x07\x01\x00";
const MAX_BLOCKS: usize = 65_536;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum RarFormat {
    Rar4,
    Rar5,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct RarFileHead {
    pub format: RarFormat,
    pub name: String,
    pub data_start: u64,
    pub data_len: u64,
    /// The whole member's size from the file header, when the header carries
    /// one. A split volume repeats it.
    pub member_size: Option<u64>,
    /// RAR5 only: the header key when the archive encrypts its headers
    /// (`-hp`). The end-of-archive walk needs it.
    pub header_key: Option<[u8; 32]>,
    /// RAR5 only: how this volume's part of the member is encrypted.
    pub crypt: Option<FileCrypt>,
    /// The member's data continues from the previous volume.
    pub split_before: bool,
    /// The member's data continues in the next volume.
    pub split_after: bool,
}

/// One encrypted data area: the derived key, the KDF inputs it came from and
/// the area's CBC IV.
#[derive(Clone, PartialEq, Eq)]
pub(crate) struct FileCrypt {
    pub key: [u8; 32],
    pub kdf_count: u8,
    pub salt: [u8; 16],
    pub iv: [u8; 16],
    /// The record's 8-byte password check, when it carries one. Public header
    /// data: kept so a stored layout can prove a re-derived key still matches.
    pub check: Option<[u8; 8]>,
}

impl std::fmt::Debug for FileCrypt {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("FileCrypt")
            .field("kdf_count", &self.kdf_count)
            .finish_non_exhaustive()
    }
}

#[cfg(test)]
#[derive(Debug)]
pub(crate) enum ParsedHead {
    Complete(RarFileHead),
    /// More bytes from the start of the volume are needed.
    NeedMore,
}

/// The file blocks found at the start of a volume, in order.
#[derive(Debug)]
pub(crate) enum ParsedHeads {
    /// At least one file block. A volume can open with small members (an
    /// `.nfo`, a `.jpg`) before the member that spans volumes; the scan stops
    /// after the first block that is split across volumes.
    Complete(Vec<RarFileHead>),
    /// More bytes from the start of the volume are needed.
    NeedMore(u64),
}

/// A block needs bytes the prefix lacks. Before any file block is found that
/// is a request for more; once one is found, reading on is only worth it
/// while the bytes are within `limit`.
fn more(heads: Vec<RarFileHead>, needed: u64, limit: usize) -> ParsedHeads {
    if heads.is_empty() || needed <= limit as u64 {
        ParsedHeads::NeedMore(needed)
    } else {
        ParsedHeads::Complete(heads)
    }
}

#[derive(Debug)]
enum ParseError {
    Invalid(String),
    Unsupported(String),
}

impl From<ParseError> for OpenError {
    fn from(error: ParseError) -> Self {
        match error {
            ParseError::Invalid(detail) => invalid(detail),
            ParseError::Unsupported(reason) => unsupported(reason),
        }
    }
}

fn le16(bytes: &[u8], at: usize) -> Option<u16> {
    Some(u16::from_le_bytes(
        bytes.get(at..at.checked_add(2)?)?.try_into().ok()?,
    ))
}

fn le32(bytes: &[u8], at: usize) -> Option<u32> {
    Some(u32::from_le_bytes(
        bytes.get(at..at.checked_add(4)?)?.try_into().ok()?,
    ))
}

fn crc16(bytes: &[u8]) -> u16 {
    (atlas::parity::crc32(bytes) & 0xffff) as u16
}

/// Parse the first file block of a volume's beginning.
#[cfg(test)]
pub(crate) fn parse_head(
    head: &[u8],
    format: RarFormat,
    password: &Password,
) -> Result<ParsedHead, OpenError> {
    Ok(match parse_heads(head, format, password, 0)? {
        ParsedHeads::Complete(heads) => match heads.into_iter().next() {
            Some(head) => ParsedHead::Complete(head),
            None => return Err(invalid("RAR volume has no file block")),
        },
        ParsedHeads::NeedMore(_) => ParsedHead::NeedMore,
    })
}

/// Parse the file blocks at a volume's beginning. With `limit` 0 only the
/// first is returned. Otherwise the scan goes on past a member that ends in
/// this volume, while the next block lies within `limit` bytes of the
/// volume's start, and stops after a member that is split across volumes.
pub(crate) fn parse_heads(
    head: &[u8],
    format: RarFormat,
    password: &Password,
    limit: usize,
) -> Result<ParsedHeads, OpenError> {
    match format {
        RarFormat::Rar4 => parse4(head, limit),
        RarFormat::Rar5 => parse5(head, password, limit),
    }
}

fn parse4(head: &[u8], limit: usize) -> Result<ParsedHeads, OpenError> {
    if head.len() < MARK4.len() {
        return Ok(ParsedHeads::NeedMore(MARK4.len() as u64));
    }
    if !head.starts_with(MARK4) {
        return Err(invalid("RAR4 marker is missing"));
    }
    let mut pos = MARK4.len();
    let mut heads: Vec<RarFileHead> = Vec::new();
    for _ in 0..MAX_BLOCKS {
        let Some(base) = head.get(pos..) else {
            return Ok(more(heads, (pos as u64).saturating_add(7), limit));
        };
        if base.len() < 7 {
            return Ok(more(heads, (pos as u64).saturating_add(7), limit));
        }
        let (Some(ty), Some(flags), Some(size)) =
            (base.get(2).copied(), le16(base, 3), le16(base, 5))
        else {
            return Ok(more(heads, (pos as u64).saturating_add(7), limit));
        };
        let size = usize::from(size);
        if size < 7 {
            return Err(invalid(format!("RAR4 block at {pos} has size {size}")));
        }
        let header_end = pos
            .checked_add(size)
            .ok_or_else(|| invalid("RAR4 header overflows"))?;
        let Some(header) = head.get(pos..header_end) else {
            return Ok(more(heads, header_end as u64, limit));
        };
        if matches!(ty, 0x73 | 0x74 | 0x7a) {
            let covered = if ty == 0x73 && flags & 0x0002 != 0 {
                header.get(2..13)
            } else {
                header.get(2..)
            };
            let stored = le16(header, 0).unwrap_or(0);
            if covered.is_none_or(|bytes| crc16(bytes) != stored) {
                return Err(invalid(format!("RAR4 block at {pos} failed its CRC")));
            }
        }
        match ty {
            0x73 => {
                if flags & 0x0080 != 0 {
                    return Err(unsupported("RAR4 archive has encrypted headers"));
                }
                pos = header_end;
            }
            0x74 => {
                if size < 32 {
                    return Err(invalid(format!(
                        "RAR4 file header at {pos} is {size} bytes"
                    )));
                }
                if flags & 0x0004 != 0 {
                    return Err(unsupported("RAR4 member is encrypted"));
                }
                // A directory entry (window bits 0xE0) carries no data: step
                // over it, as RAR5 does with its directory flag.
                if flags & 0x00e0 == 0x00e0 {
                    pos = header_end;
                    continue;
                }
                let method = header.get(25).copied().unwrap_or(0);
                if method != 0x30 {
                    return Err(unsupported(format!(
                        "RAR4 member is compressed (method 0x{method:02x})"
                    )));
                }
                let large = flags & 0x0100 != 0;
                let pack_low = le32(header, 7).unwrap_or(0);
                let unp_low = le32(header, 11).unwrap_or(0);
                let (high_pack, high_unp, name_at) = if large {
                    (
                        le32(header, 32).unwrap_or(0),
                        le32(header, 36).unwrap_or(0),
                        40usize,
                    )
                } else {
                    (0, 0, 32usize)
                };
                let name_len = usize::from(le16(header, 26).unwrap_or(0));
                let name_end = name_at
                    .checked_add(name_len)
                    .filter(|end| *end <= header.len())
                    .ok_or_else(|| invalid("RAR4 file name runs past its header"))?;
                let name = header
                    .get(name_at..name_end)
                    .map(|bytes| String::from_utf8_lossy(bytes).into_owned())
                    .unwrap_or_default();
                let data_len = u64::from(pack_low) | (u64::from(high_pack) << 32);
                let unpacked = u64::from(unp_low) | (u64::from(high_unp) << 32);
                if data_len == 0 {
                    if unpacked == 0 {
                        // An empty file carries no data: step over it, as for
                        // a directory, and keep looking for the member.
                        pos = header_end;
                        continue;
                    }
                    return Err(invalid(format!("RAR4 member {name:?} has no data")));
                }
                let member_size = Some(unpacked);
                let split_before = flags & 0x0001 != 0;
                let split_after = flags & 0x0002 != 0;
                heads.push(RarFileHead {
                    format: RarFormat::Rar4,
                    name,
                    data_start: header_end as u64,
                    data_len,
                    member_size,
                    header_key: None,
                    crypt: None,
                    split_before,
                    split_after,
                });
                if limit == 0 || split_before || split_after {
                    return Ok(ParsedHeads::Complete(heads));
                }
                pos = usize::try_from(data_len)
                    .ok()
                    .and_then(|len| header_end.checked_add(len))
                    .unwrap_or(usize::MAX);
            }
            0x7b => {
                if heads.is_empty() {
                    return Err(invalid("RAR4 volume ends before a file block"));
                }
                return Ok(ParsedHeads::Complete(heads));
            }
            _ => {
                let mut add = 0u64;
                if flags & 0x8000 != 0 {
                    add = u64::from(le32(header, 7).unwrap_or(0));
                    if flags & 0x0100 != 0 {
                        add |= u64::from(le32(header, 32).unwrap_or(0)) << 32;
                    }
                }
                pos = header_end
                    .checked_add(usize::try_from(add).unwrap_or(usize::MAX))
                    .ok_or_else(|| invalid("RAR4 block skip overflows"))?;
            }
        }
    }
    if heads.is_empty() {
        Err(invalid("RAR4 has too many blocks before a file"))
    } else {
        Ok(ParsedHeads::Complete(heads))
    }
}

/// One RAR5 block's framing, with the absolute offset of its body.
struct Block5<'a> {
    total: usize,
    ty: u64,
    flags: u64,
    data: u64,
    inner: &'a [u8],
    /// Body bytes from the end of the fixed fields (after `inner`) to the end
    /// of the block, including the extra area.
    end: usize,
}

fn parse_block5<'a>(bytes: &'a [u8], base: u64) -> Result<Option<Block5<'a>>, ParseError> {
    if bytes.len() < 5 {
        return Ok(None);
    }
    if le32(bytes, 0).is_none() {
        return Err(ParseError::Invalid("short RAR5 CRC".into()));
    }
    let mut size = 0usize;
    let mut size_len = 0usize;
    loop {
        let Some(byte) = bytes.get(4 + size_len).copied() else {
            return Ok(None);
        };
        size |= usize::from(byte & 0x7f) << (7 * size_len);
        size_len += 1;
        if byte & 0x80 == 0 {
            break;
        }
        if size_len == 3 {
            return Err(ParseError::Invalid(format!(
                "RAR5 block at {} has an oversized size field",
                base + 4
            )));
        }
    }
    if size == 0 {
        return Err(ParseError::Invalid(format!(
            "RAR5 block at {} has size 0",
            base
        )));
    }
    let total = 4usize
        .checked_add(size_len)
        .and_then(|n| n.checked_add(size))
        .ok_or_else(|| ParseError::Invalid("RAR5 block size overflows".into()))?;
    let Some(body) = bytes.get(4..total) else {
        return Ok(None);
    };
    if le32(bytes, 0) != Some(atlas::parity::crc32(body)) {
        return Err(ParseError::Invalid(format!(
            "RAR5 block at {} failed its CRC",
            base
        )));
    }
    let inner = body
        .get(size_len..)
        .ok_or_else(|| ParseError::Invalid("RAR5 body is shorter than its size field".into()))?;
    let mut at = 0usize;
    let ty =
        vint(inner, &mut at).ok_or_else(|| ParseError::Invalid("RAR5 block has no type".into()))?;
    let flags = vint(inner, &mut at)
        .ok_or_else(|| ParseError::Invalid("RAR5 block has no flags".into()))?;
    let extra = if flags & 1 != 0 {
        usize::try_from(
            vint(inner, &mut at)
                .ok_or_else(|| ParseError::Invalid("RAR5 block has no extra size".into()))?,
        )
        .map_err(|_| ParseError::Invalid("RAR5 extra size does not fit".into()))?
    } else {
        0
    };
    let data = if flags & 2 != 0 {
        vint(inner, &mut at)
            .ok_or_else(|| ParseError::Invalid("RAR5 block has no data size".into()))?
    } else {
        0
    };
    // A file block's own fields follow the type/flags/extra/data vints, and
    // the extra area (if any) closes the block. Hand the file parser the body
    // with the common header removed, and the end of its own fields relative
    // to that slice.
    let inner_end = inner
        .len()
        .checked_sub(extra)
        .filter(|end| *end >= at)
        .ok_or_else(|| ParseError::Invalid("RAR5 extra area runs past its header".into()))?;
    let file_body = inner
        .get(at..)
        .ok_or_else(|| ParseError::Invalid("RAR5 body is shorter than its header".into()))?;
    Ok(Some(Block5 {
        total,
        ty,
        flags,
        data,
        inner: file_body,
        end: inner_end - at,
    }))
}

fn parse5(head: &[u8], password: &Password, limit: usize) -> Result<ParsedHeads, OpenError> {
    parse5_inner(head, password, limit).map_err(OpenError::from)
}

/// An encrypted header on disk: a 16-byte IV, then the CRC, size vint and
/// body under AES-256-CBC, padded to a whole block. Returns the plaintext
/// (CRC first, so `parse_block5` checks it as usual) and the bytes the block
/// takes on disk, or the length of `bytes` it needs.
fn decrypt_header5(
    bytes: &[u8],
    key: &[u8; 32],
) -> Result<Result<(Vec<u8>, usize), usize>, ParseError> {
    let Some(sealed) = bytes.get(..2 * BLOCK) else {
        return Ok(Err(2 * BLOCK));
    };
    let iv: [u8; 16] = sealed[..BLOCK].try_into().unwrap_or([0; 16]);
    let mut first = [0u8; BLOCK];
    first.copy_from_slice(&sealed[BLOCK..]);
    rar5_crypt::decrypt(key, &iv, &mut first);
    let mut at = 4usize;
    let size = vint(&first, &mut at)
        .filter(|_| at <= 7)
        .ok_or_else(|| ParseError::Invalid("RAR5 encrypted header has no size".into()))?;
    let framed = usize::try_from(size)
        .ok()
        .and_then(|size| size.checked_add(at))
        .and_then(|total| rar5_crypt::align(total as u64))
        .and_then(|padded| usize::try_from(padded).ok())
        .ok_or_else(|| ParseError::Invalid("RAR5 encrypted header size overflows".into()))?;
    let on_disk = framed + BLOCK;
    let Some(sealed) = bytes.get(BLOCK..on_disk) else {
        return Ok(Err(on_disk));
    };
    let mut plain = sealed.to_vec();
    rar5_crypt::decrypt(key, &iv, &mut plain);
    Ok(Ok((plain, on_disk)))
}

/// Fixed-size field reader for the encryption records.
fn take<const N: usize>(bytes: &[u8], at: &mut usize) -> Option<[u8; N]> {
    let field = bytes.get(*at..at.checked_add(N)?)?.try_into().ok()?;
    *at += N;
    Some(field)
}

/// The fields an archive encryption header (type 4) or a file encryption
/// record (extra type 1) share: version, flags, KDF count, salt, then for a
/// file record the IV, then the optional password check.
struct CryptFields {
    kdf_count: u8,
    salt: [u8; 16],
    iv: Option<[u8; 16]>,
    check: Option<[u8; 8]>,
}

fn crypt_fields(bytes: &[u8], with_iv: bool, what: &str) -> Result<CryptFields, ParseError> {
    let bad = || ParseError::Invalid(format!("RAR5 {what} is truncated"));
    let mut at = 0usize;
    let version = vint(bytes, &mut at).ok_or_else(bad)?;
    if version != 0 {
        return Err(ParseError::Unsupported(format!(
            "RAR5 {what} uses encryption version {version}"
        )));
    }
    let flags = vint(bytes, &mut at).ok_or_else(bad)?;
    let [kdf_count] = take::<1>(bytes, &mut at).ok_or_else(bad)?;
    if kdf_count > rar5_crypt::MAX_KDF_COUNT {
        return Err(ParseError::Invalid(format!(
            "RAR5 {what} asks for 2^{kdf_count} KDF iterations"
        )));
    }
    let salt = take::<16>(bytes, &mut at).ok_or_else(bad)?;
    let iv = if with_iv {
        Some(take::<16>(bytes, &mut at).ok_or_else(bad)?)
    } else {
        None
    };
    let check =
        if flags & 1 != 0 {
            let field = take::<12>(bytes, &mut at).ok_or_else(bad)?;
            Some(rar5_crypt::check_field(&field).ok_or_else(|| {
                ParseError::Invalid(format!("RAR5 {what} password check is damaged"))
            })?)
        } else {
            None
        };
    Ok(CryptFields {
        kdf_count,
        salt,
        iv,
        check,
    })
}

/// Derive the key for `fields` and refuse a password the header's check value
/// rejects.
fn key_for(fields: &CryptFields, password: &Password) -> Result<Option<[u8; 32]>, ParseError> {
    if !password.is_set() {
        return Ok(None);
    }
    let keys = password
        .keys(&fields.salt, fields.kdf_count)
        .ok_or_else(|| {
            ParseError::Invalid(format!(
                "RAR5 asks for 2^{} KDF iterations",
                fields.kdf_count
            ))
        })?;
    if fields
        .check
        .is_some_and(|check| !rar5_crypt::check_matches(&check, &keys.check))
    {
        return Err(ParseError::Invalid(
            "RAR5 password does not match the archive".into(),
        ));
    }
    Ok(Some(keys.key))
}

fn parse5_inner(head: &[u8], password: &Password, limit: usize) -> Result<ParsedHeads, ParseError> {
    if head.len() < MARK5.len() {
        return Ok(ParsedHeads::NeedMore(MARK5.len() as u64));
    }
    if !head.starts_with(MARK5) {
        return Err(ParseError::Invalid("RAR5 marker is missing".into()));
    }
    let mut header_key: Option<[u8; 32]> = None;
    let mut pos = MARK5.len();
    let mut heads: Vec<RarFileHead> = Vec::new();
    for _ in 0..MAX_BLOCKS {
        let Some(base) = head.get(pos..) else {
            return Ok(more(heads, (pos as u64).saturating_add(5), limit));
        };
        let decrypted;
        let (block, on_disk) = match &header_key {
            None => match parse_block5(base, pos as u64)? {
                Some(block) => {
                    let total = block.total;
                    (block, total)
                }
                None => return Ok(more(heads, (pos as u64).saturating_add(5), limit)),
            },
            Some(key) => match decrypt_header5(base, key)? {
                Ok((plain, on_disk)) => {
                    decrypted = plain;
                    let block = parse_block5(&decrypted, pos as u64)?.ok_or_else(|| {
                        ParseError::Invalid(format!(
                            "RAR5 encrypted block at {pos} is shorter than its size"
                        ))
                    })?;
                    (block, on_disk)
                }
                Err(needed) => {
                    return Ok(more(
                        heads,
                        (pos as u64).saturating_add(needed as u64),
                        limit,
                    ));
                }
            },
        };
        let next = pos
            .checked_add(on_disk)
            .ok_or_else(|| ParseError::Invalid("RAR5 position overflows".into()))?;
        match block.ty {
            1 => {
                pos = next;
            }
            4 => {
                if header_key.is_some() {
                    return Err(ParseError::Invalid(
                        "RAR5 archive has two encryption headers".into(),
                    ));
                }
                if !password.is_set() {
                    return Err(ParseError::Unsupported(
                        "RAR5 archive has encrypted headers and the NZB carries no password".into(),
                    ));
                }
                let fields = crypt_fields(block.inner, false, "archive encryption header")?;
                header_key = key_for(&fields, password)?;
                pos = next;
            }
            5 => {
                if heads.is_empty() {
                    return Err(ParseError::Invalid(
                        "RAR5 volume ends before a file block".into(),
                    ));
                }
                return Ok(ParsedHeads::Complete(heads));
            }
            2 => {
                let mut at = 0usize;
                let file_flags = vint(block.inner, &mut at)
                    .ok_or_else(|| ParseError::Invalid("RAR5 file block has no flags".into()))?;
                let unpacked = vint(block.inner, &mut at)
                    .ok_or_else(|| ParseError::Invalid("RAR5 file block has no size".into()))?;
                let _attributes = vint(block.inner, &mut at).ok_or_else(|| {
                    ParseError::Invalid("RAR5 file block has no attributes".into())
                })?;
                if file_flags & 2 != 0 {
                    at = at
                        .checked_add(4)
                        .ok_or_else(|| ParseError::Invalid("RAR5 mtime overflows".into()))?;
                }
                if file_flags & 4 != 0 {
                    at = at
                        .checked_add(4)
                        .ok_or_else(|| ParseError::Invalid("RAR5 crc overflows".into()))?;
                }
                let compression = vint(block.inner, &mut at)
                    .ok_or_else(|| ParseError::Invalid("RAR5 file has no method".into()))?;
                let _host = vint(block.inner, &mut at)
                    .ok_or_else(|| ParseError::Invalid("RAR5 file has no host".into()))?;
                let name_len =
                    usize::try_from(vint(block.inner, &mut at).ok_or_else(|| {
                        ParseError::Invalid("RAR5 file has no name length".into())
                    })?)
                    .map_err(|_| ParseError::Invalid("RAR5 name length does not fit".into()))?;
                let name_end = at
                    .checked_add(name_len)
                    .filter(|end| *end <= block.end)
                    .ok_or_else(|| ParseError::Invalid("RAR5 name runs past its header".into()))?;
                let name = block
                    .inner
                    .get(at..name_end)
                    .map(|bytes| String::from_utf8_lossy(bytes).into_owned())
                    .unwrap_or_default();
                let area = block.inner.get(block.end..).unwrap_or_default();
                let crypt = match crypt_record(area) {
                    None => None,
                    Some(_) if !password.is_set() => {
                        return Err(ParseError::Unsupported(format!(
                            "RAR5 member {name:?} is encrypted and the NZB carries no password"
                        )));
                    }
                    Some(record) => {
                        let fields = crypt_fields(record, true, "file encryption record")?;
                        let key = key_for(&fields, password)?.ok_or_else(|| {
                            ParseError::Unsupported(format!(
                                "RAR5 member {name:?} is encrypted and the NZB carries no password"
                            ))
                        })?;
                        Some(FileCrypt {
                            key,
                            kdf_count: fields.kdf_count,
                            salt: fields.salt,
                            iv: fields.iv.unwrap_or_default(),
                            check: fields.check,
                        })
                    }
                };
                let method = (compression >> 7) & 7;
                if method != 0 {
                    return Err(ParseError::Unsupported(format!(
                        "RAR5 member {name:?} is compressed (method {method})"
                    )));
                }
                if file_flags & 1 != 0 {
                    // directory: skip its (empty) data and keep looking
                    pos = usize::try_from(block.data)
                        .ok()
                        .and_then(|data| next.checked_add(data))
                        .ok_or_else(|| ParseError::Invalid("RAR5 position overflows".into()))?;
                    continue;
                }
                if block.data == 0 {
                    return Err(ParseError::Invalid(format!(
                        "RAR5 member {name:?} has no data"
                    )));
                }
                if crypt.is_some() && block.data % BLOCK as u64 != 0 {
                    return Err(ParseError::Invalid(format!(
                        "RAR5 encrypted member {name:?} has {} packed bytes, not whole AES blocks",
                        block.data
                    )));
                }
                let member_size = (file_flags & 8 == 0).then_some(unpacked);
                let split_before = block.flags & 0x08 != 0;
                let split_after = block.flags & 0x10 != 0;
                heads.push(RarFileHead {
                    format: RarFormat::Rar5,
                    name,
                    data_start: next as u64,
                    data_len: block.data,
                    member_size,
                    header_key,
                    crypt,
                    split_before,
                    split_after,
                });
                if limit == 0 || split_before || split_after {
                    return Ok(ParsedHeads::Complete(heads));
                }
                pos = usize::try_from(block.data)
                    .ok()
                    .and_then(|data| next.checked_add(data))
                    .unwrap_or(usize::MAX);
            }
            _ => {
                let skip = usize::try_from(block.data)
                    .map_err(|_| ParseError::Invalid("RAR5 data size does not fit".into()))?;
                pos = next
                    .checked_add(skip)
                    .ok_or_else(|| ParseError::Invalid("RAR5 position overflows".into()))?;
            }
        }
    }
    if heads.is_empty() {
        Err(ParseError::Invalid(
            "RAR5 has too many blocks before a file".into(),
        ))
    } else {
        Ok(ParsedHeads::Complete(heads))
    }
}

/// Little-endian base-128 vint, rejecting a tenth byte above 1.
fn vint(bytes: &[u8], pos: &mut usize) -> Option<u64> {
    let mut value = 0u64;
    for i in 0..10u32 {
        let byte = *bytes.get(*pos)?;
        *pos += 1;
        if i == 9 && byte > 1 {
            return None;
        }
        value |= u64::from(byte & 0x7f) << (7 * i);
        if byte & 0x80 == 0 {
            return Some(value);
        }
    }
    None
}

/// A RAR5 file's encryption record (extra-area type 1): its payload after the
/// type field.
fn crypt_record(area: &[u8]) -> Option<&[u8]> {
    let mut pos = 0usize;
    while pos < area.len() {
        let size = vint(area, &mut pos).and_then(|size| usize::try_from(size).ok())?;
        if size == 0 {
            return None;
        }
        let end = pos.checked_add(size).filter(|end| *end <= area.len())?;
        let mut at = pos;
        if vint(area, &mut at) == Some(1) {
            return area.get(at..end);
        }
        pos = end;
    }
    None
}

/// Walk from a file data block's end to the end-of-archive block, returning
/// the volume length the headers imply.
pub(crate) async fn expected_end<S: ByteSource>(
    volume: &Volume<S>,
    format: RarFormat,
    header_key: Option<&[u8; 32]>,
    data_end: u64,
) -> Result<u64, OpenError> {
    let length = volume.length().map_err(OpenError::from)?;
    let mut pos = data_end;
    for _ in 0..MAX_BLOCKS {
        if pos == length && format == RarFormat::Rar4 {
            // RAR4's ENDARC (0x7B) block is optional; standard scene 50 MB
            // volumes created with `rar -en` end cleanly right after the file
            // data block, with `data_start + data_len == volume.length()`.
            return Ok(length);
        }
        if pos >= length {
            return Err(mismatch(
                pos,
                length,
                "archive header says data ends at the volume end or later",
            ));
        }
        let remaining = length - pos;
        // Start small; a block bigger than the buffer (an encrypted header's
        // IV and padding, a quick-open record, a long extra area) grows it and
        // reads again, up to the probe cap.
        let mut want = remaining.min(64);
        let next = loop {
            let mut buf = vec![0u8; usize::try_from(want).unwrap_or(END_WALK_CAP)];
            volume
                .read_at(pos, &mut buf)
                .await
                .map_err(OpenError::from)?;
            let walked = match format {
                RarFormat::Rar4 => walk4_block(&buf, pos)?,
                RarFormat::Rar5 => walk5_block(&buf, pos, header_key)?,
            };
            let Walk::Short(needed) = walked else {
                break walked;
            };
            let grown = needed
                .unwrap_or(0)
                .max(want.saturating_mul(2))
                .min(remaining);
            if grown <= want || grown > END_WALK_CAP as u64 {
                return Err(mismatch(
                    pos + needed.unwrap_or(want + 1),
                    pos + want,
                    "archive end walk is short",
                ));
            }
            want = grown;
        };
        match next {
            Walk::End(end) => return Ok(end),
            Walk::Short(_) => unreachable!("the read loop grows past a short walk"),
            Walk::Next(next) => {
                if next <= pos || next > length {
                    return Err(mismatch(
                        pos,
                        length,
                        "archive block runs past the volume's yEnc extent",
                    ));
                }
                pos = next;
            }
        }
    }
    Err(invalid("archive has too many blocks before its end"))
}

/// The most zero padding accepted after a volume's end-of-archive block.
pub(crate) const MAX_ZERO_PADDING: u64 = 64 * 1024;

/// Accept the bytes in `[expected_end, length)` only when they are a bounded
/// run of zeros.
///
/// Some release tools pad each volume with 0x00 to a round size (100,000,000
/// or 100 MiB) after the end-of-archive block, so the headers imply a shorter
/// volume than the yEnc extents (WI-4440). The padding is read, never
/// assumed: a non-zero byte, a run above [`MAX_ZERO_PADDING`], or an
/// `expected_end` past the volume end is still a size mismatch, so a
/// truncated or otherwise oversized volume is refused. Member offsets and
/// lengths come from the file header and are unaffected.
pub(crate) async fn check_zero_padding<S: ByteSource>(
    volume: &Volume<S>,
    expected_end: u64,
    length: u64,
) -> Result<(), OpenError> {
    if expected_end >= length {
        return Err(mismatch(
            expected_end,
            length,
            format!(
                "RAR volume {:?} has no trailing padding to check",
                volume.name
            ),
        ));
    }
    let padding = length - expected_end;
    if padding > MAX_ZERO_PADDING {
        return Err(mismatch(
            expected_end,
            length,
            format!(
                "RAR volume {:?} has {padding} bytes after its end block, above the {MAX_ZERO_PADDING}-byte padding cap",
                volume.name
            ),
        ));
    }
    let mut tail = vec![0u8; usize::try_from(padding).unwrap_or(0)];
    volume
        .read_at(expected_end, &mut tail)
        .await
        .map_err(OpenError::from)?;
    if tail.iter().any(|byte| *byte != 0) {
        return Err(mismatch(
            expected_end,
            length,
            format!(
                "RAR volume {:?} has non-zero bytes after its end block",
                volume.name
            ),
        ));
    }
    Ok(())
}

enum Walk {
    /// The end-of-archive block, with the absolute offset just past it.
    End(u64),
    Next(u64),
    /// The buffer ends inside the block; it needs this many bytes from the
    /// block's start, when the framing says.
    Short(Option<u64>),
}

/// The most the end walk reads for one block, as for a volume head.
const END_WALK_CAP: usize = 1024 * 1024;

fn walk4_block(buf: &[u8], pos: u64) -> Result<Walk, OpenError> {
    if buf.len() < 7 {
        return Err(mismatch(
            pos + 7,
            pos + buf.len() as u64,
            "RAR4 end walk is short",
        ));
    }
    let ty = buf.get(2).copied().unwrap_or(0);
    let flags = le16(buf, 3).unwrap_or(0);
    let size = usize::from(le16(buf, 5).unwrap_or(0));
    if size < 7 {
        return Err(invalid(format!("RAR4 block at {pos} has size {size}")));
    }
    let header_end = pos
        .checked_add(size as u64)
        .ok_or_else(|| invalid("RAR4 block end overflows"))?;
    if ty == 0x7b {
        return Ok(Walk::End(header_end));
    }
    let mut next = header_end;
    if flags & 0x8000 != 0 {
        let low = le32(buf, 7).unwrap_or(0);
        let high = if flags & 0x0100 != 0 {
            // The high pack-size word sits at offset 32 of the header. A
            // header that ends before byte 36 has no such word; the bytes
            // there are member data.
            if size < 36 {
                return Err(invalid(format!(
                    "RAR4 large-file block at {pos} has size {size}, under 36"
                )));
            }
            // Fewer than 36 bytes read: ask for enough to see the word.
            match le32(buf, 32) {
                Some(high) => high,
                None => return Ok(Walk::Short(Some(36))),
            }
        } else {
            0
        };
        next = next
            .checked_add(u64::from(low) | (u64::from(high) << 32))
            .ok_or_else(|| invalid("RAR4 block data overflows"))?;
    }
    Ok(Walk::Next(next))
}

fn walk5_block(buf: &[u8], pos: u64, header_key: Option<&[u8; 32]>) -> Result<Walk, OpenError> {
    if buf.len() < 5 {
        return Ok(Walk::Short(Some(5)));
    }
    let decrypted;
    let (bytes, on_disk) = match header_key {
        None => (buf, None),
        Some(key) => match decrypt_header5(buf, key)? {
            Ok((plain, on_disk)) => {
                decrypted = plain;
                (decrypted.as_slice(), Some(on_disk))
            }
            Err(needed) => return Ok(Walk::Short(Some(needed as u64))),
        },
    };
    let block = match parse_block5(bytes, pos) {
        Ok(Some(block)) => block,
        Ok(None) => return Ok(Walk::Short(None)),
        Err(error) => return Err(error.into()),
    };
    let on_disk = on_disk.unwrap_or(block.total) as u64;
    if block.ty == 5 {
        return Ok(Walk::End(pos + on_disk));
    }
    let mut next = pos
        .checked_add(on_disk)
        .ok_or_else(|| invalid("RAR5 block end overflows"))?;
    if block.data != 0 {
        next = next
            .checked_add(block.data)
            .ok_or_else(|| invalid("RAR5 data end overflows"))?;
    }
    Ok(Walk::Next(next))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn rar5_file_block(method: u64, encrypted: bool) -> Vec<u8> {
        fn vint(mut value: u64) -> Vec<u8> {
            let mut out = Vec::new();
            loop {
                let mut byte = (value & 0x7f) as u8;
                value >>= 7;
                if value != 0 {
                    byte |= 0x80;
                }
                out.push(byte);
                if value == 0 {
                    return out;
                }
            }
        }
        let mut header = Vec::new();
        header.extend(vint(2)); // file block
        header.extend(vint(0x02 | if encrypted { 0x01 } else { 0 })); // data, maybe extra
        if encrypted {
            // The extra area holds one record: type 1, one byte of payload.
            header.extend(vint(2));
        }
        header.extend(vint(7)); // data size
        header.extend(vint(0x02)); // file flags: mtime
        header.extend(vint(7)); // unpacked
        header.extend(vint(0)); // attributes
        header.extend(0u32.to_le_bytes());
        header.extend(vint(method << 7));
        header.extend(vint(1));
        header.extend(vint(9));
        header.extend(b"movie.mkv");
        if encrypted {
            header.extend(vint(1)); // extra record type 1: encryption
            header.extend(vint(1));
        }
        let mut framed = vint(header.len() as u64);
        framed.extend(header);
        let mut out = MARK5.to_vec();
        out.extend_from_slice(&atlas::parity::crc32(&framed).to_le_bytes());
        out.extend(framed);
        out
    }

    #[test]
    fn compressed_and_encrypted_rar5_are_unsupported() {
        for (method, encrypted, message) in [(1, false, "compressed"), (0, true, "encrypted")] {
            let head = rar5_file_block(method, encrypted);
            let error = parse_head(&head, RarFormat::Rar5, &Password::new(None)).unwrap_err();
            assert!(
                error.to_string().contains(message),
                "expected {message}, got {error}"
            );
            assert!(matches!(error, OpenError::Unsupported { .. }));
        }
    }

    fn encrypted_set(encrypt_headers: bool, data: &[u8], volumes: usize) -> Vec<Vec<u8>> {
        nzbvfs_fixture::rar::rar5_encrypted_volumes(
            "movie.mkv",
            data,
            volumes,
            &nzbvfs_fixture::rar::Rar5Password {
                password: "hunter2",
                kdf_count: 3,
                encrypt_headers,
            },
        )
    }

    #[test]
    fn encrypted_rar5_without_a_password_is_unsupported() {
        for (encrypt_headers, needle) in [
            (true, "encrypted headers and the NZB carries no password"),
            (false, "is encrypted and the NZB carries no password"),
        ] {
            let volume = encrypted_set(encrypt_headers, b"payload", 1).pop().unwrap();
            let error = parse_head(&volume, RarFormat::Rar5, &Password::new(None)).unwrap_err();
            assert!(error.to_string().contains(needle), "got {error}");
            assert!(matches!(error, OpenError::Unsupported { .. }));
        }
    }

    #[test]
    fn a_wrong_rar5_password_is_a_distinct_invalid_error() {
        for encrypt_headers in [true, false] {
            let volume = encrypted_set(encrypt_headers, b"payload", 1).pop().unwrap();
            let error =
                parse_head(&volume, RarFormat::Rar5, &Password::new(Some("nope"))).unwrap_err();
            assert_eq!(error, invalid("RAR5 password does not match the archive"));
        }
    }

    #[test]
    fn the_walker_finds_encrypted_rar5_data_and_the_volume_end() {
        let data: Vec<u8> = (0..5000u32).map(|n| n as u8).collect();
        for encrypt_headers in [true, false] {
            let volume = encrypted_set(encrypt_headers, &data, 1).pop().unwrap();
            let password = Password::new(Some("hunter2"));
            let ParsedHead::Complete(head) =
                parse_head(&volume, RarFormat::Rar5, &password).unwrap()
            else {
                panic!("a whole volume must parse");
            };
            assert_eq!(head.name, "movie.mkv");
            assert_eq!(head.data_len, 5008, "padded to whole blocks");
            assert_eq!(head.member_size, Some(data.len() as u64));
            assert_eq!(head.header_key.is_some(), encrypt_headers);
            let crypt = head.crypt.expect("the member is encrypted");
            let start = head.data_start as usize;
            let mut plain = volume[start..start + head.data_len as usize].to_vec();
            rar5_crypt::decrypt(&crypt.key, &crypt.iv, &mut plain);
            assert_eq!(&plain[..data.len()], data.as_slice());

            let data_end = head.data_start + head.data_len;
            let length = match parse_tail(&volume, data_end, head.header_key.as_ref()) {
                Walk::End(end) => end,
                _ => panic!("the end block follows the data"),
            };
            assert_eq!(length, volume.len() as u64);
            // A buffer that stops inside the block asks for more, not an error.
            let at = data_end as usize;
            assert!(matches!(
                walk5_block(
                    &volume[at..volume.len() - 1],
                    data_end,
                    head.header_key.as_ref()
                )
                .unwrap(),
                Walk::Short(_)
            ));
        }
    }

    fn parse_tail(volume: &[u8], at: u64, key: Option<&[u8; 32]>) -> Walk {
        walk5_block(&volume[at as usize..], at, key).unwrap()
    }

    /// Rewrite a fixture RAR4 file header's method or encryption flag and fix
    /// up its 16-bit header CRC so the walker reaches the refusal, not a CRC
    /// failure.
    fn patch_rar4(volume: &mut [u8], method: u8, password: bool) {
        let header = MARK4.len() + 13;
        let flags_at = header + 3;
        let mut flags = le16(volume, flags_at).unwrap();
        if password {
            flags |= 0x0004;
        }
        volume[flags_at..flags_at + 2].copy_from_slice(&flags.to_le_bytes());
        volume[header + 25] = method;
        let size = usize::from(le16(volume, header + 5).unwrap());
        let crc = crc16(&volume[header + 2..header + size]);
        volume[header..header + 2].copy_from_slice(&crc.to_le_bytes());
    }

    #[test]
    fn compressed_and_encrypted_rar4_are_unsupported() {
        for (method, password, message) in [(0x31, false, "compressed"), (0x30, true, "encrypted")]
        {
            let mut volume = nzbvfs_fixture::rar::rar4_volumes("movie.mkv", b"payload", 1)
                .pop()
                .unwrap();
            patch_rar4(&mut volume, method, password);
            let error = parse_head(&volume, RarFormat::Rar4, &Password::new(None)).unwrap_err();
            assert!(
                error.to_string().contains(message),
                "expected {message}, got {error}"
            );
            assert!(matches!(error, OpenError::Unsupported { .. }));
        }
    }

    #[test]
    fn the_walker_finds_the_stored_data_and_the_end_of_a_rar4_volume() {
        let data: Vec<u8> = (0..5000u32).map(|n| n as u8).collect();
        let volume = nzbvfs_fixture::rar::rar4_volumes("movie.mkv", &data, 1)
            .pop()
            .unwrap();
        let ParsedHead::Complete(head) =
            parse_head(&volume, RarFormat::Rar4, &Password::new(None)).unwrap()
        else {
            panic!("a whole volume must parse");
        };
        assert_eq!(head.name, "movie.mkv");
        assert_eq!(head.data_len, data.len() as u64);
        assert_eq!(head.member_size, Some(data.len() as u64));
        assert_eq!(
            &volume[head.data_start as usize..(head.data_start + head.data_len) as usize],
            data.as_slice()
        );
    }

    #[test]
    fn the_walker_finds_the_stored_data_and_the_end_of_a_rar5_volume() {
        let data: Vec<u8> = (0..5000u32).map(|n| n as u8).collect();
        let volume = nzbvfs_fixture::rar::rar5_volumes("movie.mkv", &data, 1)
            .pop()
            .unwrap();
        let ParsedHead::Complete(head) =
            parse_head(&volume, RarFormat::Rar5, &Password::new(None)).unwrap()
        else {
            panic!("a whole volume must parse");
        };
        assert_eq!(head.name, "movie.mkv");
        assert_eq!(head.data_len, data.len() as u64);
        assert_eq!(head.member_size, Some(data.len() as u64));
        assert_eq!(
            &volume[head.data_start as usize..(head.data_start + head.data_len) as usize],
            data.as_slice()
        );
    }

    /// A synthetic RAR4 block: CRC, type, flags, size, then `body` (the bytes
    /// from offset 7). The CRC is the low 16 bits of CRC32 over the rest.
    fn block4(ty: u8, flags: u16, body: &[u8]) -> Vec<u8> {
        let size = 7 + body.len();
        let mut out = vec![0u8; 2];
        out.push(ty);
        out.extend_from_slice(&flags.to_le_bytes());
        out.extend_from_slice(&(size as u16).to_le_bytes());
        out.extend_from_slice(body);
        let crc = crc16(&out[2..]);
        out[0..2].copy_from_slice(&crc.to_le_bytes());
        out
    }

    /// A RAR4 file header with `pack`/`unp` sizes (the high words go in the
    /// large-file extension when `large`), method 0x30 and the given name.
    fn file4(name: &str, flags: u16, pack: u64, unp: u64, large: bool) -> Vec<u8> {
        let mut body = vec![0u8; 25];
        body[0..4].copy_from_slice(&(pack as u32).to_le_bytes());
        body[4..8].copy_from_slice(&(unp as u32).to_le_bytes());
        body[18] = 0x30;
        body[19..21].copy_from_slice(&(name.len() as u16).to_le_bytes());
        let mut flags = flags | 0x8000;
        if large {
            flags |= 0x0100;
            body.extend_from_slice(&((pack >> 32) as u32).to_le_bytes());
            body.extend_from_slice(&((unp >> 32) as u32).to_le_bytes());
        }
        body.extend_from_slice(name.as_bytes());
        block4(0x74, flags, &body)
    }

    fn main4() -> Vec<u8> {
        block4(0x73, 0, &[0u8; 6])
    }

    #[test]
    fn a_rar4_directory_entry_is_skipped_not_refused() {
        // Directory flag bits 0xE0, no data, then a real file.
        let mut volume = MARK4.to_vec();
        volume.extend(main4());
        volume.extend(file4("dir", 0x00e0, 0, 0, false));
        let file_at = volume.len();
        volume.extend(file4("dir/movie.mkv", 0, 4, 4, false));
        let data_at = volume.len() as u64;
        volume.extend_from_slice(b"data");
        let ParsedHead::Complete(head) =
            parse_head(&volume, RarFormat::Rar4, &Password::new(None)).unwrap()
        else {
            panic!("a whole volume must parse");
        };
        assert!(file_at > 0);
        assert_eq!(head.name, "dir/movie.mkv");
        assert_eq!(head.data_start, data_at);
        assert_eq!(head.data_len, 4);
    }

    #[test]
    fn a_rar4_empty_file_is_skipped_not_refused() {
        // A zero-length, non-directory file before the real member.
        let mut volume = MARK4.to_vec();
        volume.extend(main4());
        volume.extend(file4("empty.bin", 0, 0, 0, false));
        volume.extend(file4("movie.mkv", 0, 4, 4, false));
        let data_at = volume.len() as u64;
        volume.extend_from_slice(b"data");
        let ParsedHead::Complete(head) =
            parse_head(&volume, RarFormat::Rar4, &Password::new(None)).unwrap()
        else {
            panic!("a whole volume must parse");
        };
        assert_eq!(head.name, "movie.mkv");
        assert_eq!(head.data_start, data_at);
        assert_eq!(head.data_len, 4);
    }

    #[test]
    fn a_rar4_file_declaring_size_but_no_data_is_still_refused() {
        let mut volume = MARK4.to_vec();
        volume.extend(main4());
        volume.extend(file4("lost.bin", 0, 0, 9, false));
        let error = parse_head(&volume, RarFormat::Rar4, &Password::new(None)).unwrap_err();
        assert!(error.to_string().contains("has no data"), "{error}");
    }

    #[test]
    fn rar4_large_block_sizes_use_the_high_word_in_parse_and_walk() {
        let pack: u64 = (3 << 32) | 0x10;
        let unp: u64 = (5 << 32) | 0x20;
        let header = file4("big.bin", 0, pack, unp, true);
        let mut volume = MARK4.to_vec();
        volume.extend(main4());
        let file_at = volume.len() as u64;
        volume.extend(&header);
        let header_end = volume.len() as u64;
        // The head parse needs only the header; data is not present.
        let ParsedHead::Complete(head) =
            parse_head(&volume, RarFormat::Rar4, &Password::new(None)).unwrap()
        else {
            panic!("a whole header must parse");
        };
        assert_eq!(head.data_len, pack);
        assert_eq!(head.member_size, Some(unp));
        assert_eq!(head.data_start, header_end);
        // The end walk must agree with the head parse.
        let Walk::Next(next) = walk4_block(&volume[file_at as usize..], file_at).unwrap() else {
            panic!("a file block is not the end");
        };
        assert_eq!(next, header_end + pack);
    }

    #[test]
    fn the_rar4_end_walk_without_the_large_flag_ignores_the_high_slot() {
        let header = file4("small.bin", 0, 10, 10, false);
        let Walk::Next(next) = walk4_block(&header, 100).unwrap() else {
            panic!("a file block is not the end");
        };
        assert_eq!(next, 100 + header.len() as u64 + 10);
    }

    #[test]
    fn a_rar4_large_flag_block_shorter_than_36_bytes_is_invalid() {
        // Flags: has-data (0x8000) and large (0x0100), but the header is only
        // 17 bytes. The bytes at offset 32 are member data, not a size word.
        let mut buf = block4(0x74, 0x8000 | 0x0100, &[0u8; 10]);
        assert!(buf.len() < 36);
        buf.resize(40, 0);
        buf[32..36].copy_from_slice(&1u32.to_le_bytes());
        let error = walk4_block(&buf, 100)
            .err()
            .expect("a short header is refused");
        assert!(error.to_string().contains("under 36"), "{error}");
    }

    #[test]
    fn a_rar4_large_flag_block_cut_before_byte_36_asks_for_more() {
        let header = file4("big.bin", 0, 10, 10, true);
        assert!(header.len() > 36);
        assert!(matches!(
            walk4_block(&header[..35], 100),
            Ok(Walk::Short(Some(36)))
        ));
        // With the high word in view the walk goes on.
        assert!(matches!(walk4_block(&header[..36], 100), Ok(Walk::Next(_))));
    }

    /// Walk a synthetic volume from `at` with the end walk, as `expected_end`
    /// does, returning the offset just past its end-of-archive block.
    fn walk4_to_end(volume: &[u8], mut at: u64) -> u64 {
        for _ in 0..16 {
            match walk4_block(&volume[at as usize..], at).unwrap() {
                Walk::End(end) => return end,
                Walk::Next(next) => at = next,
                Walk::Short(_) => panic!("fixture block is whole"),
            }
        }
        panic!("no end block");
    }

    #[test]
    fn walk4_lands_on_the_volume_end_for_a_middle_part() {
        // Unit check of the RAR4 block walker only: a middle part with
        // split-before and split-after, a header-declared packed length, then
        // the end block. The walk must land exactly on the volume length.
        // It does not exercise `open` or `read_at`; the unprobed-middle
        // exactness check (gh#24 item 3) is a separate item.
        let data = [7u8; 300];
        let mut volume = MARK4.to_vec();
        volume.extend(main4());
        volume.extend(file4("movie.mkv", 0x0003, data.len() as u64, 9_000, false));
        volume.extend_from_slice(&data);
        let end_at = volume.len() as u64;
        volume.extend(block4(0x7b, 0, &[]));
        let length = volume.len() as u64;
        let head_end = MARK4.len() as u64 + main4().len() as u64;
        assert_eq!(walk4_to_end(&volume, head_end), length);
        // A header that understates its data lands inside the payload, not on
        // the end block, so the caller's extent check catches it.
        let mut short = MARK4.to_vec();
        short.extend(main4());
        short.extend(file4("movie.mkv", 0x0003, 100, 9_000, false));
        short.extend_from_slice(&data);
        short.extend(block4(0x7b, 0, &[]));
        let mut at = head_end;
        let mut lands_on_end = false;
        for _ in 0..4 {
            let Some(rest) = short.get(at as usize..) else {
                break;
            };
            match walk4_block(rest, at) {
                Ok(Walk::End(_)) => {
                    lands_on_end = true;
                    break;
                }
                Ok(Walk::Next(next)) => at = next,
                _ => break,
            }
        }
        assert!(
            !lands_on_end,
            "an understated length must not reach the end block"
        );
        assert!(end_at < length);
    }

    /// A [`ByteSource`] whose `fetch` is never expected to be called. The
    /// `expected_end` cases exercised here short-circuit on the `pos` vs
    /// `length` comparison before any `read_at`.
    struct NeverFetched;

    impl crate::source::ByteSource for NeverFetched {
        async fn fetch(
            &self,
            _id: &crate::source::MessageId,
            _hint: crate::source::SizeHint,
        ) -> Result<crate::source::Decoded, crate::source::ArticleError> {
            panic!("NeverFetched.fetch must not be called")
        }
    }

    fn empty_volume(length: u64) -> Volume<NeverFetched> {
        let segments = vec![crate::layout::SegmentRef {
            message_id: "<x@y>".into(),
            number: 1,
            encoded_bytes: length.max(1),
        }];
        let volume = Volume::new("v".into(), segments, std::sync::Arc::new(NeverFetched)).unwrap();
        volume.set_length(length).unwrap();
        volume
    }

    #[tokio::test]
    async fn rar4_data_ending_at_volume_end_without_endarc_is_accepted() {
        let length = 50_000_000;
        let volume = empty_volume(length);
        let got = expected_end(&volume, RarFormat::Rar4, None, length)
            .await
            .expect("RAR4 pos == length is ok (ENDARC is optional)");
        assert_eq!(got, length);
    }

    #[tokio::test]
    async fn rar4_data_past_volume_end_is_still_a_mismatch() {
        let length = 50_000_000;
        let volume = empty_volume(length);
        let error = expected_end(&volume, RarFormat::Rar4, None, length + 1)
            .await
            .expect_err("RAR4 pos > length remains a size mismatch");
        assert!(error.to_string().contains("volume end or later"), "{error}");
    }

    #[tokio::test]
    async fn rar5_data_ending_at_volume_end_without_endarc_is_refused() {
        let length = 50_000_000;
        let volume = empty_volume(length);
        let error = expected_end(&volume, RarFormat::Rar5, None, length)
            .await
            .expect_err("RAR5 pos == length is a mismatch (ENDARC is mandatory)");
        assert!(error.to_string().contains("volume end or later"), "{error}");
    }
}
