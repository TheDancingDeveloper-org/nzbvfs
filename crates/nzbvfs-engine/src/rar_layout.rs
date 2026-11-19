//! RAR4/RAR5 block walking: the data offset and length Atlas's `rar.rs` does
//! not expose.
//!
//! Atlas lists inner names, sizes and encryption. It does not tell a caller
//! where the packed bytes start. This walker does: it verifies each header's
//! CRC, rejects compressed and encrypted entries before any read, and returns
//! the first non-directory file block's `(data_start, data_len)`. The same
//! primitives walk to the end-of-archive block so a volume's header length can
//! be checked against its yEnc extents.

use crate::error::{OpenError, invalid, mismatch, unsupported};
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
}

#[derive(Debug)]
pub(crate) enum ParsedHead {
    Complete(RarFileHead),
    /// More bytes from the start of the volume are needed.
    NeedMore(u64),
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
pub(crate) fn parse_head(head: &[u8], format: RarFormat) -> Result<ParsedHead, OpenError> {
    match format {
        RarFormat::Rar4 => parse4(head),
        RarFormat::Rar5 => parse5(head),
    }
}

fn parse4(head: &[u8]) -> Result<ParsedHead, OpenError> {
    if head.len() < MARK4.len() {
        return Ok(ParsedHead::NeedMore(MARK4.len() as u64));
    }
    if !head.starts_with(MARK4) {
        return Err(invalid("RAR4 marker is missing"));
    }
    let mut pos = MARK4.len();
    for _ in 0..MAX_BLOCKS {
        let Some(base) = head.get(pos..) else {
            return Ok(ParsedHead::NeedMore(pos as u64 + 7));
        };
        if base.len() < 7 {
            return Ok(ParsedHead::NeedMore(pos as u64 + 7));
        }
        let (Some(ty), Some(flags), Some(size)) =
            (base.get(2).copied(), le16(base, 3), le16(base, 5))
        else {
            return Ok(ParsedHead::NeedMore(pos as u64 + 7));
        };
        let size = usize::from(size);
        if size < 7 {
            return Err(invalid(format!("RAR4 block at {pos} has size {size}")));
        }
        let header_end = pos
            .checked_add(size)
            .ok_or_else(|| invalid("RAR4 header overflows"))?;
        let Some(header) = head.get(pos..header_end) else {
            return Ok(ParsedHead::NeedMore(header_end as u64));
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
                if data_len == 0 {
                    return Err(invalid(format!("RAR4 member {name:?} has no data")));
                }
                let member_size = Some(u64::from(unp_low) | (u64::from(high_unp) << 32));
                return Ok(ParsedHead::Complete(RarFileHead {
                    format: RarFormat::Rar4,
                    name,
                    data_start: header_end as u64,
                    data_len,
                    member_size,
                }));
            }
            0x7b => {
                return Err(invalid("RAR4 volume ends before a file block"));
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
    Err(invalid("RAR4 has too many blocks before a file"))
}

/// One RAR5 block's framing, with the absolute offset of its body.
struct Block5<'a> {
    total: usize,
    ty: u64,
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
        data,
        inner: file_body,
        end: inner_end - at,
    }))
}

fn parse5(head: &[u8]) -> Result<ParsedHead, OpenError> {
    parse5_inner(head).map_err(OpenError::from)
}

fn parse5_inner(head: &[u8]) -> Result<ParsedHead, ParseError> {
    if head.len() < MARK5.len() {
        return Ok(ParsedHead::NeedMore(MARK5.len() as u64));
    }
    if !head.starts_with(MARK5) {
        return Err(ParseError::Invalid("RAR5 marker is missing".into()));
    }
    let mut pos = MARK5.len();
    for _ in 0..MAX_BLOCKS {
        let Some(base) = head.get(pos..) else {
            return Ok(ParsedHead::NeedMore(pos as u64 + 5));
        };
        let block = match parse_block5(base, pos as u64)? {
            Some(block) => block,
            None => return Ok(ParsedHead::NeedMore(pos as u64 + 5)),
        };
        let total = block.total;
        match block.ty {
            1 => {
                pos = pos
                    .checked_add(total)
                    .ok_or_else(|| ParseError::Invalid("RAR5 position overflows".into()))?;
            }
            4 => {
                return Err(ParseError::Unsupported(
                    "RAR5 archive has encrypted headers".into(),
                ));
            }
            5 => {
                return Err(ParseError::Invalid(
                    "RAR5 volume ends before a file block".into(),
                ));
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
                if encrypted_record(area) {
                    return Err(ParseError::Unsupported(format!(
                        "RAR5 member {name:?} is encrypted"
                    )));
                }
                let method = (compression >> 7) & 7;
                if method != 0 {
                    return Err(ParseError::Unsupported(format!(
                        "RAR5 member {name:?} is compressed (method {method})"
                    )));
                }
                if file_flags & 1 != 0 {
                    // directory: skip its (empty) data and keep looking
                    pos = pos
                        .checked_add(total)
                        .and_then(|n| n.checked_add(usize::try_from(block.data).ok()?))
                        .ok_or_else(|| ParseError::Invalid("RAR5 position overflows".into()))?;
                    continue;
                }
                if block.data == 0 {
                    return Err(ParseError::Invalid(format!(
                        "RAR5 member {name:?} has no data"
                    )));
                }
                let member_size = (file_flags & 8 == 0).then_some(unpacked);
                return Ok(ParsedHead::Complete(RarFileHead {
                    format: RarFormat::Rar5,
                    name,
                    data_start: (pos + total) as u64,
                    data_len: block.data,
                    member_size,
                }));
            }
            _ => {
                let skip = usize::try_from(block.data)
                    .map_err(|_| ParseError::Invalid("RAR5 data size does not fit".into()))?;
                pos = pos
                    .checked_add(total)
                    .and_then(|n| n.checked_add(skip))
                    .ok_or_else(|| ParseError::Invalid("RAR5 position overflows".into()))?;
            }
        }
    }
    Err(ParseError::Invalid(
        "RAR5 has too many blocks before a file".into(),
    ))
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

/// A RAR5 file's encryption record (extra-area type 1).
fn encrypted_record(area: &[u8]) -> bool {
    let mut pos = 0usize;
    while pos < area.len() {
        let Some(size) = vint(area, &mut pos).and_then(|size| usize::try_from(size).ok()) else {
            return false;
        };
        if size == 0 {
            return false;
        }
        let Some(end) = pos.checked_add(size).filter(|end| *end <= area.len()) else {
            return false;
        };
        let mut at = pos;
        if vint(area, &mut at) == Some(1) {
            return true;
        }
        pos = end;
    }
    false
}

/// Walk from a file data block's end to the end-of-archive block, returning
/// the volume length the headers imply.
pub(crate) async fn expected_end<S: ByteSource>(
    volume: &Volume<S>,
    format: RarFormat,
    data_end: u64,
) -> Result<u64, OpenError> {
    let length = volume.length().map_err(OpenError::from)?;
    let mut pos = data_end;
    for _ in 0..MAX_BLOCKS {
        if pos >= length {
            return Err(mismatch(
                pos,
                length,
                "archive header says data ends at the volume end or later",
            ));
        }
        let remaining = length - pos;
        let want = usize::try_from(remaining.min(64)).unwrap_or(64);
        let mut buf = vec![0u8; want];
        volume
            .read_at(pos, &mut buf)
            .await
            .map_err(OpenError::from)?;
        let next = match format {
            RarFormat::Rar4 => walk4_block(&buf, pos)?,
            RarFormat::Rar5 => walk5_block(&buf, pos)?,
        };
        match next {
            Walk::End(end) => return Ok(end),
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

enum Walk {
    /// The end-of-archive block, with the absolute offset just past it.
    End(u64),
    Next(u64),
}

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
        let high: u32 = 0;
        next = next
            .checked_add(u64::from(low) | (u64::from(high) << 32))
            .ok_or_else(|| invalid("RAR4 block data overflows"))?;
    }
    Ok(Walk::Next(next))
}

fn walk5_block(buf: &[u8], pos: u64) -> Result<Walk, OpenError> {
    if buf.len() < 5 {
        return Err(mismatch(
            pos + 5,
            pos + buf.len() as u64,
            "RAR5 end walk is short",
        ));
    }
    let block = match parse_block5(buf, pos) {
        Ok(Some(block)) => block,
        Ok(None) => {
            return Err(mismatch(
                pos + 5,
                pos + buf.len() as u64,
                "RAR5 end walk is short",
            ));
        }
        Err(error) => return Err(error.into()),
    };
    if block.ty == 5 {
        return Ok(Walk::End(pos + block.total as u64));
    }
    let mut next = pos
        .checked_add(block.total as u64)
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
            let error = parse_head(&head, RarFormat::Rar5).unwrap_err();
            assert!(
                error.to_string().contains(message),
                "expected {message}, got {error}"
            );
            assert!(matches!(error, OpenError::Unsupported { .. }));
        }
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
            let error = parse_head(&volume, RarFormat::Rar4).unwrap_err();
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
        let ParsedHead::Complete(head) = parse_head(&volume, RarFormat::Rar4).unwrap() else {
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
        let ParsedHead::Complete(head) = parse_head(&volume, RarFormat::Rar5).unwrap() else {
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
}
