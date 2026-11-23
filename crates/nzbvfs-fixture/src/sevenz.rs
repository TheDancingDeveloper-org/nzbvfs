//! A minimal stored 7z archive: one file, the Copy coder, no encryption.

const MAGIC: &[u8; 6] = b"7z\xbc\xaf\x27\x1c";

/// 7z's NUMBER: `n` leading one-bits in the first byte say `n` bytes follow.
fn number(value: u64) -> Vec<u8> {
    if value < 0x80 {
        return vec![value as u8];
    }
    for extra in 1..=8usize {
        let high = if extra == 8 { 0 } else { value >> (8 * extra) };
        let fits = if extra == 8 {
            high == 0
        } else {
            high <= u64::from(0x7f_u8 >> extra)
        };
        if !fits {
            continue;
        }
        let mut out = Vec::with_capacity(extra + 1);
        let leading = if extra == 8 {
            0xff
        } else {
            0xffu8 << (8 - extra)
        };
        out.push(leading | high as u8);
        for i in 0..extra {
            out.push((value >> (8 * i)) as u8);
        }
        return out;
    }
    // u64::MAX: all eight extra bytes, high bits all ones.
    let mut out = vec![0xff];
    out.extend_from_slice(&value.to_le_bytes());
    out
}

/// A 7z archive holding `data` as `member_name`, stored (not compressed).
pub fn sevenz_stored(member_name: &str, data: &[u8]) -> Vec<u8> {
    sevenz_stored_with(member_name, data, None)
}

fn sevenz_stored_with(member_name: &str, data: &[u8], lzma2: Option<&[u8]>) -> Vec<u8> {
    let next_header = end_header(member_name, data.len() as u64, lzma2);
    let mut file = Vec::with_capacity(32 + data.len() + next_header.len());
    file.extend_from_slice(MAGIC);
    file.extend_from_slice(&[0x00, 0x04]); // format version 0.4

    // The start header's CRC covers the offset, size and CRC that follow it.
    let mut start = Vec::with_capacity(20);
    // The end header follows the packed data, at `data.len()` from byte 32.
    start.extend_from_slice(&(data.len() as u64).to_le_bytes());
    start.extend_from_slice(&(next_header.len() as u64).to_le_bytes());
    start.extend_from_slice(&crc32fast::hash(&next_header).to_le_bytes());
    file.extend_from_slice(&crc32fast::hash(&start).to_le_bytes());
    file.extend_from_slice(&start);
    file.extend_from_slice(data);
    file.extend_from_slice(&next_header);
    file
}

/// A stored 7z archive cut into `count` byte pieces (`name.7z.001`, ...), the
/// way 7-Zip's `-v` option writes a split set. The pieces concatenate back into
/// the single archive; the last one is the shortest.
pub fn sevenz_volumes(member_name: &str, data: &[u8], count: usize) -> Vec<Vec<u8>> {
    split_bytes(sevenz_stored(member_name, data), count)
}

/// A 7z archive whose one folder uses the LZMA2 coder. The packed bytes are
/// `data` as given, not a real LZMA2 stream: intake refuses the archive from
/// its header alone, before any decoding, so a refusal test needs no encoder.
pub fn sevenz_compressed(member_name: &str, data: &[u8]) -> Vec<u8> {
    let mut file = sevenz_stored_with(member_name, data, Some(&[0x21, 0x18]));
    file.shrink_to_fit();
    file
}

fn split_bytes(bytes: Vec<u8>, count: usize) -> Vec<Vec<u8>> {
    let count = count.max(1);
    let piece = bytes.len().div_ceil(count).max(1);
    bytes.chunks(piece).map(<[u8]>::to_vec).collect()
}

fn end_header(member_name: &str, size: u64, lzma2: Option<&[u8]>) -> Vec<u8> {
    let mut out = Vec::new();
    out.push(0x01); // kHeader
    streams_info(&mut out, size, lzma2);
    files_info(&mut out, member_name);
    out.push(0x00); // kEnd of header
    out
}

fn streams_info(out: &mut Vec<u8>, size: u64, lzma2: Option<&[u8]>) {
    out.push(0x04); // kMainStreamsInfo

    // PackInfo: one pack stream, starting at offset 0.
    out.push(0x06); // kPackInfo
    out.extend_from_slice(&number(0));
    out.extend_from_slice(&number(1));
    out.push(0x09); // kSize
    out.extend_from_slice(&number(size));
    out.push(0x00); // kEnd

    // UnPackInfo: one folder with one Copy coder.
    out.push(0x07); // kUnPackInfo
    out.push(0x0b); // kFolder
    out.extend_from_slice(&number(1));
    out.push(0x00); // external = 0
    out.extend_from_slice(&number(1)); // one coder
    match lzma2 {
        None => {
            out.push(0x01); // flags: id size 1, no attributes, no properties
            out.push(0x00); // coder id 0x00: Copy
        }
        Some(id_and_props) => {
            out.push(0x21); // flags: id size 1, has properties
            out.push(id_and_props[0]); // coder id 0x21: LZMA2
            out.extend_from_slice(&number(1));
            out.push(id_and_props[1]); // dictionary size property
        }
    }
    out.push(0x0c); // kCodersUnPackSize
    out.extend_from_slice(&number(size));
    out.push(0x00); // kEnd of UnPackInfo

    out.push(0x00); // kEnd of StreamsInfo
}

fn files_info(out: &mut Vec<u8>, member_name: &str) {
    out.push(0x05); // kFilesInfo
    out.extend_from_slice(&number(1)); // one file

    let mut names = Vec::new();
    names.push(0x00); // external = 0
    for unit in member_name.encode_utf16() {
        names.extend_from_slice(&unit.to_le_bytes());
    }
    names.extend_from_slice(&[0x00, 0x00]); // terminator
    out.push(0x11); // kName
    out.extend_from_slice(&number(names.len() as u64));
    out.extend_from_slice(&names);

    out.push(0x00); // kEnd of FilesInfo
}

#[cfg(test)]
mod tests {
    use super::*;

    fn decode_number(bytes: &[u8], at: usize) -> (u64, usize) {
        let first = bytes[at];
        let extra = first.leading_ones() as usize;
        let mut value = 0u64;
        for i in 0..extra {
            value |= u64::from(bytes[at + 1 + i]) << (8 * i);
        }
        if extra < 8 {
            value |= u64::from(first & (0x7f_u8 >> extra)) << (8 * extra);
        }
        (value, at + 1 + extra)
    }

    #[test]
    fn numbers_round_trip() {
        for value in [
            0u64,
            1,
            127,
            128,
            255,
            16_383,
            16_384,
            1 << 20,
            1 << 40,
            u64::MAX,
        ] {
            let encoded = number(value);
            let (decoded, used) = decode_number(&encoded, 0);
            assert_eq!(decoded, value, "number {value}");
            assert_eq!(used, encoded.len());
        }
    }
}
