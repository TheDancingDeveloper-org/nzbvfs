//! RAR5 AES-256-CBC: key derivation, the password check and random-access
//! decryption.
//!
//! RAR5 derives everything from one PBKDF2-HMAC-SHA256 chain over the
//! password and a 16-byte salt. The AES-256 key is the output after
//! `1 << kdf_count` iterations; the password-check value is the same chain
//! continued 32 iterations further, XOR-folded to 8 bytes. An archive or file
//! header stores those 8 bytes plus the first 4 bytes of their SHA-256, so a
//! wrong password is caught before any data is read.
//!
//! CBC decryption needs only the block before the one wanted:
//! `P_i = Dec(C_i) XOR C_{i-1}`, with `C_{-1}` the area's IV. A read decrypts
//! the blocks it covers and never the stream from its start.

use std::sync::Mutex;

use aes::Aes256;
use aes::cipher::{BlockDecryptMut, KeyIvInit};
use hmac::{Hmac, Mac};
use sha2::{Digest, Sha256};

pub(crate) const BLOCK: usize = 16;
/// unrar's ceiling (`CRYPT5_KDF_LG2_COUNT_MAX`): 2^24 iterations.
pub(crate) const MAX_KDF_COUNT: u8 = 24;

type HmacSha256 = Hmac<Sha256>;

/// What one password, salt and iteration count derive to.
#[derive(Clone, Copy)]
pub(crate) struct Keys {
    pub key: [u8; 32],
    /// The folded password-check value an archive or file header stores.
    pub check: [u8; 8],
}

/// Derive the AES key and the password-check value.
///
/// One HMAC chain gives both: the key after `1 << kdf_count` iterations and
/// the check value after `(1 << kdf_count) + 32`, exactly as
/// `PBKDF2-HMAC-SHA256(password, salt, n, 32)` computes each.
///
/// `None` above [`MAX_KDF_COUNT`]: the ceiling exists so no archive can ask
/// for an unbounded derivation, and a caller that got here has skipped its own
/// check rather than quietly deriving a different key.
pub(crate) fn derive(password: &str, salt: &[u8; 16], kdf_count: u8) -> Option<Keys> {
    if kdf_count > MAX_KDF_COUNT {
        return None;
    }
    let iterations = 1u32 << kdf_count;
    let mac = HmacSha256::new_from_slice(password.as_bytes())
        .unwrap_or_else(|_| unreachable!("HMAC accepts a key of any length"));
    let mut u = {
        let mut first = mac.clone();
        first.update(salt);
        first.update(&1u32.to_be_bytes());
        <[u8; 32]>::from(first.finalize().into_bytes())
    };
    let mut acc = u;
    let mut key = [0u8; 32];
    for round in 1..iterations + 32 {
        if round == iterations {
            key = acc;
        }
        let mut next = mac.clone();
        next.update(&u);
        u = next.finalize().into_bytes().into();
        for (a, b) in acc.iter_mut().zip(u) {
            *a ^= b;
        }
    }
    let mut check = [0u8; 8];
    for (index, byte) in acc.iter().enumerate() {
        check[index % 8] ^= byte;
    }
    Some(Keys { key, check })
}

/// Compare two password-check values without an early exit. They are public
/// header bytes, so this guards consistency rather than a timing side channel,
/// but the comparison costs nothing to keep branch-free.
pub(crate) fn check_matches(a: &[u8; 8], b: &[u8; 8]) -> bool {
    a.iter()
        .zip(b)
        .fold(0u8, |differing, (left, right)| differing | (left ^ right))
        == 0
}

/// Split a header's 12-byte check field into the 8-byte value, refusing a
/// field whose own SHA-256 checksum is wrong (a damaged header, not a wrong
/// password).
pub(crate) fn check_field(field: &[u8]) -> Option<[u8; 8]> {
    let value: [u8; 8] = field.get(..8)?.try_into().ok()?;
    let sum = field.get(8..12)?;
    let digest = Sha256::digest(value);
    (digest.get(..4) == Some(sum)).then_some(value)
}

/// Decrypt whole 16-byte blocks in place, `prev` being the ciphertext block
/// before `data` (or the IV when `data` starts the area).
pub(crate) fn decrypt(key: &[u8; 32], prev: &[u8; 16], data: &mut [u8]) {
    debug_assert_eq!(data.len() % BLOCK, 0, "CBC works in whole blocks");
    let mut cipher = cbc::Decryptor::<Aes256>::new(key.into(), prev.into());
    for block in data.as_chunks_mut::<BLOCK>().0 {
        cipher.decrypt_block_mut(block.into());
    }
}

/// Round `value` up to the next whole block.
pub(crate) fn align(value: u64) -> Option<u64> {
    value
        .checked_add(BLOCK as u64 - 1)
        .map(|n| n & !(BLOCK as u64 - 1))
}

/// The archive password and the keys derived from it so far.
///
/// Derivation costs `1 << kdf_count` HMACs (32768 for RAR's default), and every
/// volume of a set repeats the same salt, so the result is kept per salt.
pub(crate) struct Password {
    password: Option<String>,
    derived: Mutex<Vec<(u8, [u8; 16], Keys)>>,
}

impl Password {
    pub fn new(password: Option<&str>) -> Self {
        Password {
            password: password.map(str::to_string),
            derived: Mutex::new(Vec::new()),
        }
    }

    pub fn is_set(&self) -> bool {
        self.password.is_some()
    }

    /// The keys for this salt, or `None` when the NZB carried no password.
    pub fn keys(&self, salt: &[u8; 16], kdf_count: u8) -> Option<Keys> {
        let password = self.password.as_deref()?;
        let mut derived = self.derived.lock().unwrap_or_else(|e| e.into_inner());
        if let Some((_, _, keys)) = derived
            .iter()
            .find(|(count, known, _)| *count == kdf_count && known == salt)
        {
            return Some(*keys);
        }
        let keys = derive(password, salt, kdf_count)?;
        derived.push((kdf_count, *salt, keys));
        Some(keys)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use aes::cipher::BlockEncryptMut;

    fn hex(text: &str) -> Vec<u8> {
        (0..text.len())
            .step_by(2)
            .map(|i| u8::from_str_radix(&text[i..i + 2], 16).unwrap())
            .collect()
    }

    /// Vectors from Python: `hashlib.pbkdf2_hmac('sha256', b'nzbvfs',
    /// bytes(range(16)), n, 32)` for n = 16 and n = 48.
    #[test]
    fn the_chain_matches_pbkdf2_from_python() {
        let salt: [u8; 16] = core::array::from_fn(|i| i as u8);
        let keys = derive("nzbvfs", &salt, 4).expect("4 is a supported count");
        assert_eq!(
            keys.key.to_vec(),
            hex("e6d08690d012046363418d91d5ff16b5742d98f305bb1c8bfdd04eddbe0a65e9")
        );
        let at48 = hex("6711c2cf04e6e60e09df0418cf60276a440282ce916272de6c607d9167d044ea");
        let mut folded = [0u8; 8];
        for (i, byte) in at48.iter().enumerate() {
            folded[i % 8] ^= byte;
        }
        assert_eq!(keys.check, folded);
    }

    #[test]
    fn a_wrong_password_derives_a_different_check() {
        let salt = [7u8; 16];
        let right = derive("right", &salt, 4).unwrap();
        let wrong = derive("wrong", &salt, 4).unwrap();
        assert_ne!(right.check, wrong.check);
        let mut field = right.check.to_vec();
        field.extend_from_slice(&Sha256::digest(right.check)[..4]);
        assert_eq!(check_field(&field), Some(right.check));
        field[9] ^= 1;
        assert_eq!(check_field(&field), None, "a damaged checksum is refused");
    }

    #[test]
    fn a_count_past_the_ceiling_is_refused_not_capped() {
        let salt = [9u8; 16];
        assert!(derive("pw", &salt, MAX_KDF_COUNT).is_some());
        assert!(derive("pw", &salt, MAX_KDF_COUNT + 1).is_none());
        assert!(
            Password::new(Some("pw"))
                .keys(&salt, MAX_KDF_COUNT + 1)
                .is_none(),
            "a count past the ceiling yields no key"
        );
    }

    #[test]
    fn the_check_compare_is_exact() {
        let known = [1u8, 2, 3, 4, 5, 6, 7, 8];
        assert!(check_matches(&known, &known));
        for index in 0..8 {
            let mut other = known;
            other[index] ^= 1;
            assert!(!check_matches(&known, &other), "byte {index}");
        }
    }

    #[test]
    fn random_access_matches_decrypting_from_the_start() {
        let key = [0x42u8; 32];
        let iv = [0x24u8; 16];
        let plain: Vec<u8> = (0..4096u32).map(|n| (n * 31 + 7) as u8).collect();
        let mut sealed = plain.clone();
        let mut encryptor = cbc::Encryptor::<Aes256>::new((&key).into(), (&iv).into());
        for block in sealed.as_chunks_mut::<BLOCK>().0 {
            encryptor.encrypt_block_mut(block.into());
        }

        let mut whole = sealed.clone();
        decrypt(&key, &iv, &mut whole);
        assert_eq!(whole, plain);

        for start_block in [0usize, 1, 17, 255] {
            for blocks in [1usize, 2, 5] {
                let begin = start_block * BLOCK;
                let end = (begin + blocks * BLOCK).min(sealed.len());
                let prev: [u8; 16] = if start_block == 0 {
                    iv
                } else {
                    sealed[begin - BLOCK..begin].try_into().unwrap()
                };
                let mut part = sealed[begin..end].to_vec();
                decrypt(&key, &prev, &mut part);
                assert_eq!(part, &plain[begin..end], "blocks {start_block}+{blocks}");
            }
        }
    }

    #[test]
    fn keys_are_derived_once_per_salt() {
        let password = Password::new(Some("pw"));
        let a = password.keys(&[1; 16], 4).unwrap();
        let b = password.keys(&[1; 16], 4).unwrap();
        assert_eq!(a.key, b.key);
        assert_eq!(password.derived.lock().unwrap().len(), 1);
        assert!(Password::new(None).keys(&[1; 16], 4).is_none());
    }
}
