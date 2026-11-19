use nzbvfs_article::MessageId;
use sha2::{Digest, Sha256};

/// The on-disk name of one decoded segment: the SHA-256 of its message-id,
/// as 64 lowercase hex digits. The first two digits are its shard directory.
pub(crate) struct SegmentKey(String);

impl SegmentKey {
    pub(crate) fn for_id(id: &MessageId) -> Self {
        let digest = Sha256::digest(id.as_str().as_bytes());
        const HEX: &[u8; 16] = b"0123456789abcdef";
        let mut hex = String::with_capacity(64);
        for byte in digest {
            hex.push(HEX[(byte >> 4) as usize] as char);
            hex.push(HEX[(byte & 0x0f) as usize] as char);
        }
        SegmentKey(hex)
    }

    pub(crate) fn hex(&self) -> &str {
        &self.0
    }

    pub(crate) fn shard(&self) -> &str {
        &self.0[..2]
    }
}
