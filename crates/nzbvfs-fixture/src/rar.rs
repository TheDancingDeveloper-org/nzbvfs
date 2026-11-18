//! Minimal stored (uncompressed) RAR4 and RAR5 writers.
//!
//! Only what a fixture needs: one member, no compression, no encryption, and
//! for RAR5 a split across volumes. The headers are the real formats so
//! `atlas::archive::rar::list` (and unrar) can read them.

const MARK4: &[u8] = b"Rar!\x1a\x07\x00";
const MARK5: &[u8] = b"Rar!\x1a\x07\x01\x00";

/// A fixed DOS timestamp: 2026-11-18 00:00:00.
fn dos_time() -> u32 {
    ((2026 - 1980) << 25) | (11 << 21) | (18 << 16)
}

/// RAR5's variable-length integer: little-endian base 128.
fn vint(mut value: u64) -> Vec<u8> {
    let mut out = Vec::with_capacity(10);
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

/// One RAR5 block: CRC-32, the body length, then the body (`type, flags, ...`).
fn rar5_block(block_type: u64, block_flags: u64, data_size: Option<u64>, body: &[u8]) -> Vec<u8> {
    let mut inner = vint(block_type);
    inner.extend_from_slice(&vint(block_flags));
    if let Some(size) = data_size {
        inner.extend_from_slice(&vint(size));
    }
    inner.extend_from_slice(body);

    let mut framed = vint(inner.len() as u64);
    framed.extend_from_slice(&inner);
    let crc = crc32fast::hash(&framed);
    let mut out = Vec::with_capacity(4 + framed.len());
    out.extend_from_slice(&crc.to_le_bytes());
    out.extend_from_slice(&framed);
    out
}

/// Split `data` into `volumes` stored RAR5 volumes named `partN.rar`.
pub fn rar5_volumes(member_name: &str, data: &[u8], volumes: usize) -> Vec<Vec<u8>> {
    assert!(volumes > 0, "a RAR5 set needs at least one volume");
    let per = data.len().div_ceil(volumes).max(1);
    let mut out = Vec::with_capacity(volumes);
    for volume in 0..volumes {
        let begin = (volume * per).min(data.len());
        let end = ((volume + 1) * per).min(data.len());
        let chunk = data.get(begin..end).unwrap_or_default();
        let split_before = volume > 0;
        let split_after = volume + 1 < volumes;

        let mut bytes = MARK5.to_vec();
        // Main header: flags say this is one volume of a set.
        bytes.extend_from_slice(&rar5_block(1, 0, None, &vint(0x0001)));

        let mut block_flags = 0x02; // a data area follows
        if split_before {
            block_flags |= 0x08;
        }
        if split_after {
            block_flags |= 0x10;
        }
        let mut file_flags = 0x02; // mtime present
        if !split_after {
            // Only the last volume's header carries the whole member's CRC.
            file_flags |= 0x04;
        }
        let mut body = vint(file_flags);
        body.extend_from_slice(&vint(data.len() as u64));
        body.extend_from_slice(&vint(0x20)); // archive attribute
        body.extend_from_slice(&dos_time().to_le_bytes());
        if file_flags & 0x04 != 0 {
            body.extend_from_slice(&crc32fast::hash(data).to_le_bytes());
        }
        body.extend_from_slice(&vint(0)); // compression: RAR5, stored
        body.extend_from_slice(&vint(1)); // host OS: Unix
        body.extend_from_slice(&vint(member_name.len() as u64));
        body.extend_from_slice(member_name.as_bytes());

        bytes.extend_from_slice(&rar5_block(2, block_flags, Some(chunk.len() as u64), &body));
        bytes.extend_from_slice(chunk);
        bytes.extend_from_slice(&rar5_block(5, 0, None, &[])); // end of archive
        out.push(bytes);
    }
    out
}

/// A single-volume stored RAR4 archive.
pub fn rar4(member_name: &str, data: &[u8]) -> Vec<u8> {
    let mut out = MARK4.to_vec();

    // Main header, 13 bytes: CRC, type 0x73, flags, size, reserved.
    let mut main = vec![0u8; 13];
    main[2] = 0x73;
    main[3..5].copy_from_slice(&0u16.to_le_bytes());
    main[5..7].copy_from_slice(&13u16.to_le_bytes());
    let crc = (crc32fast::hash(&main[2..]) & 0xffff) as u16;
    main[0..2].copy_from_slice(&crc.to_le_bytes());
    out.extend_from_slice(&main);

    // File header: CRC, type 0x74, flags, size, pack size, unpack size, host,
    // file CRC, DOS time, version, method, name size, attributes, name.
    let header_size = 32 + member_name.len();
    let mut file = vec![0u8; header_size];
    file[2] = 0x74;
    // 0x8000: the packed data follows this header (`atlas` reads the skip size
    // from PACK_SIZE); 0x0002 marks a file split after this entry.
    let flags: u16 = 0x8000;
    file[3..5].copy_from_slice(&flags.to_le_bytes());
    file[5..7].copy_from_slice(&(header_size as u16).to_le_bytes());
    file[7..11].copy_from_slice(&(data.len() as u32).to_le_bytes());
    file[11..15].copy_from_slice(&(data.len() as u32).to_le_bytes());
    file[15] = 3; // Unix
    file[16..20].copy_from_slice(&crc32fast::hash(data).to_le_bytes());
    file[20..24].copy_from_slice(&dos_time().to_le_bytes());
    file[24] = 20; // unpack version 2.0
    file[25] = 0x30; // method: stored
    file[26..28].copy_from_slice(&(member_name.len() as u16).to_le_bytes());
    file[28..32].copy_from_slice(&0x20u32.to_le_bytes()); // archive attribute
    file[32..].copy_from_slice(member_name.as_bytes());
    let crc = (crc32fast::hash(&file[2..]) & 0xffff) as u16;
    file[0..2].copy_from_slice(&crc.to_le_bytes());
    out.extend_from_slice(&file);
    out.extend_from_slice(data);

    // End of archive, 7 bytes: CRC, type 0x7b, flags, size.
    let mut end = vec![0u8; 7];
    end[2] = 0x7b;
    end[5..7].copy_from_slice(&7u16.to_le_bytes());
    let crc = (crc32fast::hash(&end[2..]) & 0xffff) as u16;
    end[0..2].copy_from_slice(&crc.to_le_bytes());
    out.extend_from_slice(&end);
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rar5_splits_sum_to_the_member() {
        let data: Vec<u8> = (0..10_000u32).map(|n| n as u8).collect();
        let volumes = rar5_volumes("episode.mkv", &data, 3);
        assert_eq!(volumes.len(), 3);
        let total: usize = volumes.iter().map(|v| v.len()).sum();
        assert!(total > data.len());
    }

    #[test]
    fn vint_round_trips_small_and_large_values() {
        for value in [0u64, 1, 127, 128, 16_383, 1 << 20, u64::MAX >> 7] {
            let encoded = vint(value);
            let mut decoded = 0u64;
            for (i, byte) in encoded.iter().enumerate() {
                decoded |= u64::from(byte & 0x7f) << (7 * i);
            }
            assert_eq!(decoded, value, "vint {value}");
        }
    }
}
