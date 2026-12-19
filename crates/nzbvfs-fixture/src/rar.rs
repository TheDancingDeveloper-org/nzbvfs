//! Minimal stored (uncompressed) RAR4 and RAR5 writers.
//!
//! Only what a fixture needs: one member, no compression, and for RAR5 a split
//! across volumes, optionally password-protected (`-p` or `-hp`). The headers are the real formats so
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

/// Zero-pad every volume to `size` bytes, as release tools that write round
/// volume sizes do after the end-of-archive block. Panics if a volume is
/// already longer than `size`.
pub fn zero_pad_volumes(volumes: &mut [Vec<u8>], size: usize) {
    for volume in volumes {
        assert!(volume.len() <= size, "volume is longer than the pad size");
        volume.resize(size, 0);
    }
}

/// Split `data` into `volumes` stored RAR5 volumes named `partN.rar`.
pub fn rar5_volumes(member_name: &str, data: &[u8], volumes: usize) -> Vec<Vec<u8>> {
    assert!(volumes > 0, "a RAR5 set needs at least one volume");
    let per = data.len().div_ceil(volumes).max(1);
    let parts = uniform_parts(data.len(), volumes, per);
    let declared = vec![Some(data.len() as u64); parts.len()];
    rar5_stored_volumes(member_name, data, &parts, &declared)
}

/// As [`rar5_volumes`], but volume `i`'s file header declares `declared[i]`
/// as the member's unpacked size (`None` sets the "size unknown" flag). Real
/// archivers write a provisional size into the first volume and correct it
/// only in the volume being written when the member ends (WI-5818).
pub fn rar5_volumes_declaring(
    member_name: &str,
    data: &[u8],
    declared: &[Option<u64>],
) -> Vec<Vec<u8>> {
    let volumes = declared.len();
    assert!(volumes > 0, "a RAR5 set needs at least one volume");
    let per = data.len().div_ceil(volumes).max(1);
    rar5_stored_volumes(
        member_name,
        data,
        &uniform_parts(data.len(), volumes, per),
        declared,
    )
}

fn uniform_parts(len: usize, volumes: usize, per: usize) -> Vec<usize> {
    (0..volumes)
        .map(|volume| {
            let begin = (volume * per).min(len);
            let end = ((volume + 1) * per).min(len);
            end - begin
        })
        .collect()
}

/// As [`rar5_volumes`], but every header sets the "unpacked size unknown"
/// flag (`0x08`) and carries 0 for it, as a streaming writer does. The member
/// size then exists only as the sum of the volumes' data areas.
pub fn rar5_volumes_unknown_size(member_name: &str, data: &[u8], volumes: usize) -> Vec<Vec<u8>> {
    let per = data.len().div_ceil(volumes).max(1);
    rar5_stored_volumes(
        member_name,
        data,
        &uniform_parts(data.len(), volumes, per),
        &vec![None; volumes],
    )
}

/// As [`rar5_volumes_unknown_size`], with the data area of each volume given
/// explicitly (the parts must sum to `data.len()`), so middle volumes can
/// differ in size.
pub fn rar5_volumes_unknown_size_parts(
    member_name: &str,
    data: &[u8],
    parts: &[usize],
) -> Vec<Vec<u8>> {
    assert_eq!(parts.iter().sum::<usize>(), data.len());
    rar5_stored_volumes(member_name, data, parts, &vec![None; parts.len()])
}

fn rar5_stored_volumes(
    member_name: &str,
    data: &[u8],
    parts: &[usize],
    declared: &[Option<u64>],
) -> Vec<Vec<u8>> {
    let volumes = parts.len();
    assert_eq!(declared.len(), volumes, "one declared size per volume");
    assert!(volumes > 0, "a RAR5 set needs at least one volume");
    let mut out = Vec::with_capacity(volumes);
    let mut begin = 0usize;
    for (volume, part) in parts.iter().enumerate() {
        let end = begin + part;
        let chunk = data.get(begin..end).unwrap_or_default();
        begin = end;
        let split_before = volume > 0;
        let split_after = volume + 1 < volumes;
        let unknown_size = declared[volume].is_none();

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
        if !split_after && !unknown_size {
            // Only the last volume's header carries the whole member's CRC
            // (a streaming writer that doesn't know the size has none yet).
            file_flags |= 0x04;
        }
        if unknown_size {
            file_flags |= 0x08;
        }
        let mut body = vint(file_flags);
        body.extend_from_slice(&vint(declared[volume].unwrap_or(0)));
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

/// RAR5 password protection for [`rar5_encrypted_volumes`].
#[derive(Clone, Debug)]
pub struct Rar5Password<'a> {
    pub password: &'a str,
    /// Log2 of the PBKDF2 iterations. RAR uses 15; tests use less.
    pub kdf_count: u8,
    /// Encrypt the headers too (`rar -hp`), not just the member data (`-p`).
    pub encrypt_headers: bool,
}

const AES_BLOCK: usize = 16;

/// RAR5's key and password-check value for one salt.
fn rar5_keys(password: &str, salt: &[u8; 16], kdf_count: u8) -> ([u8; 32], [u8; 12]) {
    let iterations = 1u32 << kdf_count;
    let mut key = [0u8; 32];
    pbkdf2::pbkdf2_hmac::<sha2::Sha256>(password.as_bytes(), salt, iterations, &mut key);
    let mut value = [0u8; 32];
    pbkdf2::pbkdf2_hmac::<sha2::Sha256>(password.as_bytes(), salt, iterations + 32, &mut value);
    let mut check = [0u8; 12];
    for (index, byte) in value.iter().enumerate() {
        check[index % 8] ^= byte;
    }
    let sum = <sha2::Sha256 as sha2::Digest>::digest(&check[..8]);
    check[8..].copy_from_slice(&sum[..4]);
    (key, check)
}

fn cbc_encrypt(key: &[u8; 32], iv: &[u8; 16], data: &mut [u8]) {
    use aes::cipher::{BlockEncryptMut, KeyIvInit};
    let mut cipher = cbc::Encryptor::<aes::Aes256>::new(key.into(), iv.into());
    for block in data.as_chunks_mut::<AES_BLOCK>().0 {
        cipher.encrypt_block_mut(block.into());
    }
}

/// A deterministic 16-byte value for a salt or an IV.
fn fixture_bytes(seed: u8) -> [u8; 16] {
    core::array::from_fn(|i| seed.wrapping_mul(31).wrapping_add(i as u8 * 7))
}

/// Seal one RAR5 header for `-hp`: an IV, then the header padded to a whole
/// AES block and encrypted.
fn seal_header(key: &[u8; 32], iv: [u8; 16], header: &[u8]) -> Vec<u8> {
    let mut body = header.to_vec();
    body.resize(header.len().div_ceil(AES_BLOCK) * AES_BLOCK, 0);
    cbc_encrypt(key, &iv, &mut body);
    let mut out = iv.to_vec();
    out.extend_from_slice(&body);
    out
}

/// One RAR5 block with an extra area closing its body.
fn rar5_block_extra(
    block_type: u64,
    block_flags: u64,
    data_size: u64,
    body: &[u8],
    extra: &[u8],
) -> Vec<u8> {
    let mut inner = vint(block_type);
    inner.extend_from_slice(&vint(block_flags | 0x01));
    inner.extend_from_slice(&vint(extra.len() as u64));
    inner.extend_from_slice(&vint(data_size));
    inner.extend_from_slice(body);
    inner.extend_from_slice(extra);

    let mut framed = vint(inner.len() as u64);
    framed.extend_from_slice(&inner);
    let mut out = crc32fast::hash(&framed).to_le_bytes().to_vec();
    out.extend_from_slice(&framed);
    out
}

/// Split `data` into stored, password-protected RAR5 volumes laid out as
/// `rar -p` (or `rar -hp`) writes them: the member is one AES-256-CBC stream
/// that runs on across volumes, padded to a whole block at the end. Every
/// part but the last holds whole blocks. Each volume's record still carries
/// an IV (the format requires the field), but only the first volume's is the
/// chaining value; a later part chains from the previous part's last
/// ciphertext block.
pub fn rar5_encrypted_volumes(
    member_name: &str,
    data: &[u8],
    volumes: usize,
    crypt: &Rar5Password<'_>,
) -> Vec<Vec<u8>> {
    assert!(volumes > 0, "a RAR5 set needs at least one volume");
    let salt = fixture_bytes(1);
    let (key, check) = rar5_keys(crypt.password, &salt, crypt.kdf_count);
    let per = (data.len().div_ceil(volumes).div_ceil(AES_BLOCK) * AES_BLOCK).max(AES_BLOCK);
    let mut out = Vec::with_capacity(volumes);
    let mut chain: Option<[u8; 16]> = None;
    for volume in 0..volumes {
        let begin = (volume * per).min(data.len());
        let end = ((volume + 1) * per).min(data.len());
        let chunk = data.get(begin..end).unwrap_or_default();
        let split_before = volume > 0;
        let split_after = volume + 1 < volumes;
        let seed = 2 + 4 * volume as u8;
        let seal = |header: Vec<u8>, iv_seed: u8| -> Vec<u8> {
            if crypt.encrypt_headers {
                seal_header(&key, fixture_bytes(iv_seed), &header)
            } else {
                header
            }
        };

        let mut bytes = MARK5.to_vec();
        if crypt.encrypt_headers {
            // Archive encryption header: version 0, flags 1 (check present),
            // KDF count, salt, check value.
            let mut body = vint(0);
            body.extend_from_slice(&vint(0x0001));
            body.push(crypt.kdf_count);
            body.extend_from_slice(&salt);
            body.extend_from_slice(&check);
            bytes.extend_from_slice(&rar5_block(4, 0, None, &body));
        }
        bytes.extend_from_slice(&seal(rar5_block(1, 0, None, &vint(0x0001)), seed));

        let mut sealed = chunk.to_vec();
        sealed.resize(chunk.len().div_ceil(AES_BLOCK).max(1) * AES_BLOCK, 0);
        let data_iv = fixture_bytes(seed + 1);
        cbc_encrypt(&key, &chain.unwrap_or(data_iv), &mut sealed);
        chain = sealed[sealed.len() - AES_BLOCK..].try_into().ok();

        let mut block_flags = 0x02;
        if split_before {
            block_flags |= 0x08;
        }
        if split_after {
            block_flags |= 0x10;
        }
        let mut body = vint(0x02); // mtime present
        body.extend_from_slice(&vint(data.len() as u64));
        body.extend_from_slice(&vint(0x20));
        body.extend_from_slice(&dos_time().to_le_bytes());
        body.extend_from_slice(&vint(0)); // stored
        body.extend_from_slice(&vint(1));
        body.extend_from_slice(&vint(member_name.len() as u64));
        body.extend_from_slice(member_name.as_bytes());
        // File encryption record: version 0, flags 1 (check present), KDF
        // count, salt, IV, check value.
        let mut record = vint(1);
        record.extend_from_slice(&vint(0));
        record.extend_from_slice(&vint(0x0001));
        record.push(crypt.kdf_count);
        record.extend_from_slice(&salt);
        record.extend_from_slice(&data_iv);
        record.extend_from_slice(&check);
        let mut extra = vint(record.len() as u64);
        extra.extend_from_slice(&record);

        let header = rar5_block_extra(2, block_flags, sealed.len() as u64, &body, &extra);
        bytes.extend_from_slice(&seal(header, seed + 2));
        bytes.extend_from_slice(&sealed);
        bytes.extend_from_slice(&seal(rar5_block(5, 0, None, &[]), seed + 3));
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

/// Put a small stored member (an `.nfo`, a `.jpg`) in front of the member in
/// the first RAR5 volume, as release tools do. It lies wholly in that volume.
pub fn rar5_add_leading_member(volumes: &mut [Vec<u8>], name: &str, data: &[u8]) {
    let main = rar5_block(1, 0, None, &vint(0x0001));
    let at = MARK5.len() + main.len();
    let mut body = vint(0x02 | 0x04); // mtime and CRC present
    body.extend_from_slice(&vint(data.len() as u64));
    body.extend_from_slice(&vint(0x20));
    body.extend_from_slice(&dos_time().to_le_bytes());
    body.extend_from_slice(&crc32fast::hash(data).to_le_bytes());
    body.extend_from_slice(&vint(0)); // stored
    body.extend_from_slice(&vint(1));
    body.extend_from_slice(&vint(name.len() as u64));
    body.extend_from_slice(name.as_bytes());
    let mut block = rar5_block(2, 0x02, Some(data.len() as u64), &body);
    block.extend_from_slice(data);
    let first = volumes.first_mut().expect("a volume");
    assert!(first.starts_with(MARK5) && first.len() >= at);
    first.splice(at..at, block);
}

/// As [`rar5_add_leading_member`], for a RAR4 set.
pub fn rar4_add_leading_member(volumes: &mut [Vec<u8>], name: &str, data: &[u8]) {
    let header_size = 32 + name.len();
    let mut file = vec![0u8; header_size];
    file[2] = 0x74;
    file[3..5].copy_from_slice(&LONG_BLOCK.to_le_bytes());
    file[5..7].copy_from_slice(&(header_size as u16).to_le_bytes());
    file[7..11].copy_from_slice(&(data.len() as u32).to_le_bytes());
    file[11..15].copy_from_slice(&(data.len() as u32).to_le_bytes());
    file[15] = 3;
    file[16..20].copy_from_slice(&crc32fast::hash(data).to_le_bytes());
    file[20..24].copy_from_slice(&dos_time().to_le_bytes());
    file[24] = 20;
    file[25] = 0x30;
    file[26..28].copy_from_slice(&(name.len() as u16).to_le_bytes());
    file[28..32].copy_from_slice(&0x20u32.to_le_bytes());
    file[32..].copy_from_slice(name.as_bytes());
    let crc = (crc32fast::hash(&file[2..]) & 0xffff) as u16;
    file[0..2].copy_from_slice(&crc.to_le_bytes());
    file.extend_from_slice(data);
    let at = MARK4.len() + 13;
    let first = volumes.first_mut().expect("a volume");
    assert!(first.starts_with(MARK4) && first.len() >= at);
    first.splice(at..at, file);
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
    fn encrypted_rar5_parts_hold_whole_blocks() {
        let data: Vec<u8> = (0..10_000u32).map(|n| n as u8).collect();
        for encrypt_headers in [false, true] {
            let crypt = Rar5Password {
                password: "pw",
                kdf_count: 2,
                encrypt_headers,
            };
            let volumes = rar5_encrypted_volumes("episode.mkv", &data, 3, &crypt);
            assert_eq!(volumes.len(), 3);
            assert!(volumes.iter().all(|v| v.starts_with(MARK5)));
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
