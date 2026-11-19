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

// RAR4 header flags (`MHD_*` on the main header, `LHD_*` on a file header).
const MHD_VOLUME: u16 = 0x0001;
const MHD_NEWNUMBERING: u16 = 0x0010;
const MHD_FIRSTVOLUME: u16 = 0x0100;
const LHD_SPLIT_BEFORE: u16 = 0x0001;
const LHD_SPLIT_AFTER: u16 = 0x0002;
/// A data area follows the block header (`atlas` reads the skip size from
/// PACK_SIZE).
const LONG_BLOCK: u16 = 0x8000;

/// Split `data` into `volumes` stored RAR4 volumes, named `partN.rar` by the
/// caller.
///
/// Every volume repeats the member header: the first sets `MHD_FIRSTVOLUME`,
/// all set `MHD_VOLUME`, and the entry carries `LHD_SPLIT_AFTER` except on the
/// last volume and `LHD_SPLIT_BEFORE` except on the first. `PACK_SIZE` is the
/// bytes stored in this volume and `UNP_SIZE` the whole member, matching the
/// RAR5 writer above.
pub fn rar4_volumes(member_name: &str, data: &[u8], volumes: usize) -> Vec<Vec<u8>> {
    assert!(volumes > 0, "a RAR4 set needs at least one volume");
    let per = data.len().div_ceil(volumes).max(1);
    let mut out = Vec::with_capacity(volumes);
    for volume in 0..volumes {
        let begin = (volume * per).min(data.len());
        let end = ((volume + 1) * per).min(data.len());
        let chunk = data.get(begin..end).unwrap_or_default();
        let split_before = volume > 0;
        let split_after = volume + 1 < volumes;

        let mut bytes = MARK4.to_vec();

        // Main header, 13 bytes: CRC, type 0x73, flags, size, reserved1 (the
        // volume number in a set), reserved2.
        let mut main = vec![0u8; 13];
        main[2] = 0x73;
        let mut main_flags = 0;
        if volumes > 1 {
            main_flags |= MHD_VOLUME | MHD_NEWNUMBERING;
            if volume == 0 {
                main_flags |= MHD_FIRSTVOLUME;
            }
        }
        main[3..5].copy_from_slice(&main_flags.to_le_bytes());
        main[5..7].copy_from_slice(&13u16.to_le_bytes());
        main[7..9].copy_from_slice(&(volume as u16).to_le_bytes());
        let crc = (crc32fast::hash(&main[2..]) & 0xffff) as u16;
        main[0..2].copy_from_slice(&crc.to_le_bytes());
        bytes.extend_from_slice(&main);

        // File header: CRC, type 0x74, flags, size, pack size, unpack size,
        // host, file CRC, DOS time, version, method, name size, attributes,
        // name.
        let header_size = 32 + member_name.len();
        let mut file = vec![0u8; header_size];
        file[2] = 0x74;
        let mut flags = LONG_BLOCK;
        if split_before {
            flags |= LHD_SPLIT_BEFORE;
        }
        if split_after {
            flags |= LHD_SPLIT_AFTER;
        }
        file[3..5].copy_from_slice(&flags.to_le_bytes());
        file[5..7].copy_from_slice(&(header_size as u16).to_le_bytes());
        file[7..11].copy_from_slice(&(chunk.len() as u32).to_le_bytes());
        file[11..15].copy_from_slice(&(data.len() as u32).to_le_bytes());
        file[15] = 3; // Unix
        // A continued part carries its own CRC; the last part carries the
        // whole member's.
        let file_crc = if split_after {
            crc32fast::hash(chunk)
        } else {
            crc32fast::hash(data)
        };
        file[16..20].copy_from_slice(&file_crc.to_le_bytes());
        file[20..24].copy_from_slice(&dos_time().to_le_bytes());
        file[24] = 20; // unpack version 2.0
        file[25] = 0x30; // method: stored
        file[26..28].copy_from_slice(&(member_name.len() as u16).to_le_bytes());
        file[28..32].copy_from_slice(&0x20u32.to_le_bytes()); // archive attribute
        file[32..].copy_from_slice(member_name.as_bytes());
        let crc = (crc32fast::hash(&file[2..]) & 0xffff) as u16;
        file[0..2].copy_from_slice(&crc.to_le_bytes());
        bytes.extend_from_slice(&file);
        bytes.extend_from_slice(chunk);

        // End of archive, 7 bytes: CRC, type 0x7b, flags, size.
        let mut end = vec![0u8; 7];
        end[2] = 0x7b;
        end[5..7].copy_from_slice(&7u16.to_le_bytes());
        let crc = (crc32fast::hash(&end[2..]) & 0xffff) as u16;
        end[0..2].copy_from_slice(&crc.to_le_bytes());
        bytes.extend_from_slice(&end);
        out.push(bytes);
    }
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
    fn rar4_volumes_flag_the_split_on_every_part() {
        let data: Vec<u8> = (0..10_000u32).map(|n| n as u8).collect();
        let volumes = rar4_volumes("episode.mkv", &data, 3);
        assert_eq!(volumes.len(), 3);
        let main_at = MARK4.len();
        let file_at = main_at + 13;
        for (index, volume) in volumes.iter().enumerate() {
            let main_flags = u16::from_le_bytes([volume[main_at + 3], volume[main_at + 4]]);
            assert_eq!(main_flags & MHD_VOLUME, MHD_VOLUME);
            assert_eq!(main_flags & MHD_NEWNUMBERING, MHD_NEWNUMBERING);
            assert_eq!(
                main_flags & MHD_FIRSTVOLUME != 0,
                index == 0,
                "first volume flag"
            );
            let reserved1 = u16::from_le_bytes([volume[main_at + 7], volume[main_at + 8]]);
            assert_eq!(reserved1, index as u16, "volume number in the main header");

            let file_flags = u16::from_le_bytes([volume[file_at + 3], volume[file_at + 4]]);
            assert_eq!(file_flags & LONG_BLOCK, LONG_BLOCK);
            assert_eq!(file_flags & LHD_SPLIT_BEFORE != 0, index > 0);
            assert_eq!(
                file_flags & LHD_SPLIT_AFTER != 0,
                index + 1 < volumes.len(),
                "split-after on every part but the last"
            );
        }
        // Every part names the whole member as the unpacked size.
        for volume in &volumes {
            let unp = u32::from_le_bytes([
                volume[file_at + 11],
                volume[file_at + 12],
                volume[file_at + 13],
                volume[file_at + 14],
            ]);
            assert_eq!(unp as usize, data.len());
        }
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
